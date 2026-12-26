package sqlite_test

import (
	"database/sql"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/sqlite"
)

// seedReferencedKeys creates a parent with two referenced keys, a child that
// follows both, and a table whose trigger deletes a parent row.
func seedReferencedKeys(t *testing.T, db *sql.DB) {
	t.Helper()
	execSQL(t, db, `CREATE TABLE parent (id INTEGER PRIMARY KEY, u TEXT UNIQUE, a TEXT)`)
	execSQL(t, db, `CREATE TABLE child (
		id INTEGER PRIMARY KEY,
		parent_id INTEGER REFERENCES parent ON DELETE CASCADE ON UPDATE CASCADE,
		parent_u TEXT REFERENCES parent(u) ON DELETE CASCADE ON UPDATE CASCADE
	)`)
	execSQL(t, db, `CREATE TABLE removed (id INTEGER)`)
	execSQL(t, db, `CREATE TRIGGER remove_parent AFTER INSERT ON removed BEGIN DELETE FROM parent WHERE id = NEW.id; END`)
	execSQL(t, db, `INSERT INTO parent VALUES (1, 'x', ''), (2, 'y', '')`)
	execSQL(t, db, `INSERT INTO child VALUES (1, 1, 'x'), (2, 2, 'y')`)
}

const (
	childKeys    = `SELECT group_concat(id || ':' || parent_id || ':' || parent_u) FROM (SELECT * FROM child ORDER BY id)`
	seededKeys   = "1:1:x,2:2:y"
	pragmaOff    = `PRAGMA foreign_keys = off`
	pragmaOn     = `PRAGMA foreign_keys = on`
	parentCount  = `SELECT count(*) FROM parent`
	violationsIn = `SELECT count(*) FROM pragma_foreign_key_check`
)

// TestTransactionRefusesAStatementThatLeavesItsChildren_FailurePath runs one
// statement ahead of the pragma pair. Outside a transaction SQLite would take
// the child rows along, or refuse the statement. Here no action runs, so the
// statement itself is refused.
func TestTransactionRefusesAStatementThatLeavesItsChildren_FailurePath(t *testing.T) {
	for _, statement := range []string{
		`UPDATE parent SET id = 9 WHERE id = 1`,
		`UPDATE parent SET rowid = 9 WHERE id = 1`,
		`UPDATE "main"."Parent" SET a = '', "U" = 'z' WHERE id = 1`,
		`INSERT INTO parent VALUES (1, 'q', '') ON CONFLICT (id) DO UPDATE SET id = 9`,
		`DELETE FROM parent WHERE id = 1`,
		`WITH gone (id) AS (SELECT 1) DELETE FROM parent WHERE id IN (SELECT id FROM gone)`,
		`INSERT INTO removed VALUES (1)`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedKeys(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the statement removes or changes a key that other rows still hold: [12] row\(s\) of child reference parent; .*`+
				`run the statement in a transaction without the pragma\nSQL: `+regexp.QuoteMeta(statement))
			c.Assert(tx.Rollback(), qt.IsNil)
			c.Assert(scalar(t, db, childKeys), qt.Equals, seededKeys)
			c.Assert(scalar(t, db, parentCount), qt.Equals, "2")
		})
	}
}

// TestTransactionRefusesToExchangeParentKeys_FailurePath renumbers two parents
// so that every child row has a parent again at the end, the wrong one. Only a
// check after the first statement can see it.
func TestTransactionRefusesToExchangeParentKeys_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedReferencedKeys(t, db)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	err := executeAll(t, tx, []string{
		`UPDATE parent SET id = 100 WHERE id = 1`, `UPDATE parent SET id = 1 WHERE id = 2`, `UPDATE parent SET id = 2 WHERE id = 100`,
		pragmaOff, pragmaOn,
	})

	c.Assert(err, qt.ErrorMatches, `(?s).*1 row\(s\) of child reference parent;.*SQL: UPDATE parent SET id = 100 WHERE id = 1`)
}

// TestTransactionTakesAStatementThatKeepsTheKeys_HappyPath runs statements
// that change no referenced key, or change one where the author turned foreign
// keys off, and commits them.
func TestTransactionTakesAStatementThatKeepsTheKeys_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
		want       string
	}{
		{
			name: "no referenced key changes", want: seededKeys,
			statements: []string{
				`UPDATE parent SET a = 'id'`, `INSERT INTO parent VALUES (3, 'z', '')`, `UPDATE parent SET id = id`,
				`INSERT INTO parent VALUES (1, 'x', 'new') ON CONFLICT (id) DO UPDATE SET a = excluded.a`,
				`DELETE FROM parent WHERE id = 3`, pragmaOff, pragmaOn,
			},
		},
		{
			name: "the child rows go first", want: "2:2:y",
			statements: []string{`DELETE FROM child WHERE id = 1`, `DELETE FROM parent WHERE id = 1`, pragmaOff, pragmaOn},
		},
		{
			name: "inside the pair, with the child rows updated by hand", want: "1:9:x,2:2:y",
			statements: []string{
				pragmaOff, `UPDATE parent SET id = 9 WHERE id = 1`, `UPDATE child SET parent_id = 9 WHERE parent_id = 1`, pragmaOn,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedKeys(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, test.statements), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)

			c.Assert(scalar(t, db, childKeys), qt.Equals, test.want)
			c.Assert(scalar(t, db, violationsIn), qt.Equals, "0")
		})
	}
}

// TestTransactionLeavesAConnectionWithoutForeignKeysAlone runs on a connection
// that never enforced foreign keys. A statement outside the pair does there
// what it does in SQLite, and the check before the commit stays.
func TestTransactionLeavesAConnectionWithoutForeignKeysAlone(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	db.SetMaxOpenConns(1)
	seedReferencedKeys(t, db)
	execSQL(t, db, pragmaOff)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	c.Assert(executeAll(t, tx, []string{
		`UPDATE parent SET id = 9 WHERE id = 1`, `UPDATE child SET parent_id = 9 WHERE parent_id = 1`, pragmaOff, pragmaOn,
	}), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, childKeys), qt.Equals, "1:9:x,2:2:y")
}

// orphanedTables hold a row without its parent before the transaction begins:
// tables with and without a rowid alias, one that takes the name rowid for a
// column, one without a rowid, and one whose foreign key SQLite cannot check.
var orphanedTables = []string{
	`CREATE TABLE plain (parent_id INT REFERENCES parent(id)); INSERT INTO plain VALUES (1), (77), (77)`,
	`CREATE TABLE named ("rowid" TEXT, parent_id INT REFERENCES parent(id)); INSERT INTO named VALUES ('a', 1), ('b', 77)`,
	`CREATE TABLE keyed (id INT PRIMARY KEY, parent_id INT REFERENCES parent(id)) WITHOUT ROWID; INSERT INTO keyed VALUES (1, 1), (2, 77)`,
	`CREATE TABLE missing (gone_id INT REFERENCES gone(id)); INSERT INTO missing VALUES (1)`,
	`CREATE TABLE unchecked (parent_a TEXT REFERENCES parent(a)); INSERT INTO unchecked VALUES ('none')`,
}

func seedOrphans(t *testing.T, db *sql.DB) {
	t.Helper()
	seedReferencedKeys(t, db)
	execSQL(t, db, pragmaOff)
	for _, table := range orphanedTables {
		execSQL(t, db, table)
	}
	execSQL(t, db, pragmaOn)
}

// TestTransactionKeepsRowsThatHadNoParent_HappyPath rebuilds the parent and a
// referencing table in a database that already held rows without a parent. The
// rebuild gives those rows other rowids, and they are still the same rows.
func TestTransactionKeepsRowsThatHadNoParent_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	db.SetMaxOpenConns(1)
	seedOrphans(t, db)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	c.Assert(executeAll(t, tx, []string{
		pragmaOff, `DROP TRIGGER remove_parent`,
		`CREATE TABLE new_parent (id INTEGER PRIMARY KEY, u TEXT UNIQUE, a TEXT NOT NULL)`,
		`INSERT INTO new_parent SELECT * FROM parent`, `DROP TABLE parent`, `ALTER TABLE new_parent RENAME TO parent`,
		`CREATE TABLE new_plain (parent_id INT NOT NULL REFERENCES parent(id))`,
		`INSERT INTO new_plain SELECT parent_id FROM plain ORDER BY rowid DESC`, `DROP TABLE plain`, `ALTER TABLE new_plain RENAME TO plain`,
		pragmaOn,
	}), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT group_concat(parent_id) FROM plain`), qt.Equals, "77,77,1")
	c.Assert(scalar(t, db, childKeys), qt.Equals, seededKeys)
}

// TestTransactionRefusesOneMoreRowWithoutItsParent_FailurePath adds one such
// row to each table that already has them, or a foreign key no row can satisfy.
func TestTransactionRefusesOneMoreRowWithoutItsParent_FailurePath(t *testing.T) {
	tests := []struct {
		statement string
		want      string
	}{
		{statement: `INSERT INTO plain VALUES (77)`, want: `1 row\(s\) of plain violate the foreign key to parent`},
		{statement: `UPDATE plain SET parent_id = 78 WHERE parent_id = 77`, want: `2 row\(s\) of plain violate the foreign key to parent`},
		{statement: `INSERT INTO named VALUES ('c', 78)`, want: `1 row\(s\) of named violate the foreign key to parent`},
		{statement: `INSERT INTO keyed VALUES (3, 78)`, want: `1 row\(s\) of keyed violate the foreign key to parent`},
		{statement: `INSERT INTO missing VALUES (2)`, want: `1 row\(s\) of missing violate the foreign key to gone`},
		{
			statement: `CREATE TABLE late (parent_a TEXT REFERENCES parent(a)); INSERT INTO late VALUES ('none')`,
			want:      `foreign key mismatch - "late" referencing "parent"`,
		},
		{
			statement: `CREATE TABLE other (b TEXT); CREATE UNIQUE INDEX any_case ON other (b COLLATE NOCASE); CREATE TABLE late (other_b TEXT REFERENCES other(b))`,
			want:      `foreign key mismatch - "late" referencing "other"`,
		},
		{
			statement: `CREATE UNIQUE INDEX filled ON parent (a) WHERE a > ''; CREATE TABLE other (b TEXT); CREATE UNIQUE INDEX some ON other (b) WHERE b > '';
				CREATE TABLE late (parent_a TEXT REFERENCES parent(a), other_b TEXT REFERENCES other(b))`,
			want: `foreign key mismatch - "late" referencing "other", foreign key mismatch - "late" referencing "parent"`,
		},
		{
			statement: `ALTER TABLE unchecked ADD COLUMN second TEXT REFERENCES parent(a)`,
			want:      `foreign key mismatch - "unchecked" referencing "parent"`,
		},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			db.SetMaxOpenConns(1)
			seedOrphans(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
			c.Assert(executeAll(t, tx, []string{pragmaOff, test.statement, pragmaOn}), qt.IsNil)

			err := tx.Commit()

			c.Assert(err, qt.ErrorMatches, `sqlite: the transaction leaves rows that violate a foreign key: `+test.want)
		})
	}
}

// TestTransactionKeepsRowsThatHadNoParent_Renamed renames what identifies the
// foreign key of such rows on one side of it, or changes the type their key is
// stored in.
func TestTransactionKeepsRowsThatHadNoParent_Renamed(t *testing.T) {
	for name, statements := range map[string][]string{
		"column": {`ALTER TABLE plain RENAME COLUMN parent_id TO owner_id`},
		"table":  {`ALTER TABLE plain RENAME TO simple`},
		"both":   {`ALTER TABLE plain RENAME COLUMN parent_id TO owner_id`, `ALTER TABLE plain RENAME TO simple`},
		"parent": {`ALTER TABLE parent RENAME TO owner`},
		"type": {
			pragmaOff, `CREATE TABLE new_plain (parent_id TEXT REFERENCES parent(id))`, `INSERT INTO new_plain SELECT * FROM plain`,
			`DROP TABLE plain`, `ALTER TABLE new_plain RENAME TO plain`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			db.SetMaxOpenConns(1)
			seedOrphans(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, append(statements, pragmaOff, pragmaOn)), qt.IsNil)

			c.Assert(tx.Commit(), qt.IsNil)
		})
	}
}

// TestTransactionRefusesToTradeRowsWithoutAParent_FailurePath removes the rows
// that had no parent and loses the parent of others, so that their number
// stays the same. One table has no rowid, and the columns of another take
// every name of it.
func TestTransactionRefusesToTradeRowsWithoutAParent_FailurePath(t *testing.T) {
	for _, table := range []string{
		`CREATE TABLE link (parent_id INT PRIMARY KEY REFERENCES parent(id)) WITHOUT ROWID`,
		`CREATE TABLE link (parent_id INT REFERENCES parent(id), rowid, _rowid_, oid)`,
	} {
		t.Run(table, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			db.SetMaxOpenConns(1)
			seedReferencedKeys(t, db)
			execSQL(t, db, pragmaOff)
			execSQL(t, db, table+`; INSERT INTO link (parent_id) VALUES (1), (77)`)
			execSQL(t, db, pragmaOn)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
			c.Assert(executeAll(t, tx, []string{
				pragmaOff, `DELETE FROM link WHERE parent_id = 77`, `DELETE FROM parent WHERE id = 1`, `DELETE FROM child WHERE id = 1`, pragmaOn,
			}), qt.IsNil)

			err := tx.Commit()

			c.Assert(err, qt.ErrorMatches,
				`sqlite: the transaction leaves rows that violate a foreign key: 1 row\(s\) of link violate the foreign key to parent`)
		})
	}
}

// TestTransactionChecksTheOtherKeysOfATable_FailurePath loses the parent of a
// row by one foreign key of a table. SQLite can check none of its foreign keys,
// because the parent of another one has no key over the named column. The rows
// had their parent before, so the transaction must not leave them.
func TestTransactionChecksTheOtherKeysOfATable_FailurePath(t *testing.T) {
	for name, other := range map[string]string{
		"no index":                       ``,
		"index over a part of the rows":  `CREATE UNIQUE INDEX i ON other (a) WHERE a > 0`,
		"index with an expression":       `CREATE UNIQUE INDEX i ON other (a, abs(a))`,
		"index with another collation":   `CREATE UNIQUE INDEX i ON other (a COLLATE NOCASE)`,
		"index over one column too many": `CREATE UNIQUE INDEX i ON other (a, b)`,
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2); CREATE TABLE other (a TEXT, b INT); `+other)
			execSQL(t, db, `CREATE TABLE c (p_id INT REFERENCES p, other_a TEXT REFERENCES other (a))`)
			execSQL(t, db, `PRAGMA foreign_keys = off; INSERT INTO c VALUES (1, NULL), (8, NULL); PRAGMA foreign_keys = on`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
			c.Assert(executeAll(t, tx, []string{pragmaOff, `DELETE FROM p WHERE id = 1`, pragmaOn}), qt.IsNil)

			err := tx.Commit()

			c.Assert(err, qt.ErrorMatches, `sqlite: the transaction leaves rows that violate a foreign key: 1 row\(s\) of c violate the foreign key to p`)
		})
	}
}
