package sqlite_test

import (
	"context"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/sqlite"
)

// guardObjects counts what a guard would have left in the schema.
const guardObjects = `SELECT count(*) FROM sqlite_schema WHERE name LIKE '%guard%' OR sql LIKE '%guard%'`

// TestTransactionRefusesToMoveRowsToAnotherParent_FailurePath changes keys so
// that each child row has a parent after the statement, the wrong one. No
// check of the foreign keys can see it, only the keys the statement changed
// tell. The key columns have the types, collations and shapes that SQLite
// compares in different ways.
func TestTransactionRefusesToMoveRowsToAnotherParent_FailurePath(t *testing.T) {
	const both = ` ON DELETE CASCADE ON UPDATE CASCADE`
	tests := []struct {
		name, schema, statement string
	}{
		{
			name: "integer key", statement: `UPDATE p SET id = id - 1`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p` + both + `);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "text stored in an integer key's child", statement: `UPDATE p SET id = id - 1`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id TEXT REFERENCES p` + both + `);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "number stored in a text key's child", statement: `UPDATE p SET code = code - 1`,
			schema: `CREATE TABLE p (code TEXT PRIMARY KEY); CREATE TABLE c (p_code INT REFERENCES p` + both + `);
				INSERT INTO p VALUES ('2'), ('3'); INSERT INTO c VALUES (2)`,
		},
		{
			name: "text key that only resembles the number of the child", statement: `DELETE FROM p WHERE code = '02'`,
			schema: `CREATE TABLE p (code TEXT PRIMARY KEY); CREATE TABLE c (p_code INT REFERENCES p` + both + `);
				INSERT INTO p VALUES ('2'), ('02'); INSERT INTO c VALUES (2)`,
		},
		{
			name: "key without regard to case", statement: `UPDATE p SET code = CASE code WHEN 'a' THEN 'z' ELSE 'a' END`,
			schema: `CREATE TABLE p (code TEXT COLLATE NOCASE PRIMARY KEY); CREATE TABLE c (p_code TEXT REFERENCES p` + both + `);
				INSERT INTO p VALUES ('a'), ('b'); INSERT INTO c VALUES ('A')`,
		},
		{
			name: "two columns in another order", statement: `UPDATE p SET a = a - 1`,
			schema: `CREATE TABLE p (a INT, b INT, UNIQUE (a, b));
				CREATE TABLE c (x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (b, a)` + both + `);
				INSERT INTO p VALUES (2, 7), (3, 7); INSERT INTO c VALUES (7, 2)`,
		},
		{
			name: "the table itself", statement: `UPDATE c SET id = id - 1`,
			schema: `CREATE TABLE c (id INTEGER PRIMARY KEY, up INT REFERENCES c` + both + `);
				INSERT INTO c VALUES (2, NULL), (3, 2)`,
		},
		{
			name: "tables without a rowid", statement: `UPDATE p SET id = id - 1`,
			schema: `CREATE TABLE p (id INT PRIMARY KEY) WITHOUT ROWID;
				CREATE TABLE c (p_id INT PRIMARY KEY REFERENCES p` + both + `) WITHOUT ROWID;
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "a name with a quote", statement: `UPDATE "p""q" SET "i""d" = "i""d" - 1`,
			schema: `CREATE TABLE "p""q" ("i""d" INTEGER PRIMARY KEY); CREATE TABLE c ("p""id" INT REFERENCES "p""q"` + both + `);
				INSERT INTO "p""q" VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "through a view", statement: `UPDATE v SET id = id - 1`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p` + both + `);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2);
				CREATE VIEW v AS SELECT id FROM p;
				CREATE TRIGGER vt INSTEAD OF UPDATE ON v BEGIN UPDATE p SET id = NEW.id WHERE id = OLD.id; END`,
		},
		{
			name: "an action that sets NULL", statement: `UPDATE p SET id = id - 1`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p ON UPDATE SET NULL);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "an action for a removed parent alone", statement: `UPDATE p SET id = 9 WHERE id = 2; UPDATE p SET id = 2 WHERE id = 3`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2)`,
		},
		{
			name: "a stored generated key", statement: `UPDATE p SET mail = 'c' WHERE id = 1; UPDATE p SET mail = 'a' WHERE id = 2`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, mail TEXT, mail_key TEXT AS (lower(mail)) STORED UNIQUE);
				CREATE TABLE c (p_key TEXT REFERENCES p (mail_key)` + both + `);
				INSERT INTO p (id, mail) VALUES (1, 'A'), (2, 'b'); INSERT INTO c VALUES ('a')`,
		},
		{
			name: "a virtual generated key without an action", statement: `UPDATE p SET n = n + 5 WHERE id = 1; UPDATE p SET n = 1 WHERE id = 2`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, n INT, twice INT AS (n * 2) UNIQUE); CREATE TABLE c (p_twice INT REFERENCES p (twice));
				INSERT INTO p (id, n) VALUES (1, 1), (2, 2); INSERT INTO c VALUES (2)`,
		},
		{
			name: "a trigger behind a table that replaces rows", statement: `PRAGMA recursive_triggers = on; INSERT INTO source VALUES (1)`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p` + both + `);
				INSERT INTO p VALUES (2), (3); INSERT INTO c VALUES (2);
				CREATE TABLE source (k INT UNIQUE ON CONFLICT REPLACE); INSERT INTO source VALUES (1);
				CREATE TRIGGER t AFTER DELETE ON source BEGIN UPDATE p SET id = id - 1; END`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, test.schema)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{test.statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the statement removes or changes a key that other rows still hold: 1 row\(s\) of c reference .*`)
			c.Assert(tx.Rollback(), qt.IsNil)
			c.Assert(scalar(t, db, guardObjects), qt.Equals, "0")
		})
	}
}

// TestTransactionTakesWhatSQLiteTakes_HappyPath runs statements outside the
// pragma pair that remove or change a referenced key and leave no row behind,
// or that SQLite accepts with foreign keys enforced. It compares the outcome
// with the one SQLite gives.
func TestTransactionTakesWhatSQLiteTakes_HappyPath(t *testing.T) {
	const parents = `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE); INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c');`
	tests := []struct {
		name, schema, statement string
	}{
		{
			name: "whole table that references itself", statement: `DELETE FROM p`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, up INT REFERENCES p ON DELETE CASCADE);
				CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO p VALUES (1, NULL), (2, 1), (3, 2)`,
		},
		{
			name: "keys that end where they began", statement: `UPDATE p SET id = 6 - id`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON UPDATE CASCADE)`,
		},
		{
			name: "no action finds a parent at the end", statement: `UPDATE p SET id = id - 1`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (2)`,
		},
		{
			name: "a trigger removes the rows", statement: `DELETE FROM p WHERE id = 1`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (2);
				CREATE TRIGGER t BEFORE DELETE ON p BEGIN DELETE FROM c WHERE p_id = OLD.id; END`,
		},
		{
			name: "a trigger moves the rows", statement: `UPDATE p SET id = 9 WHERE id = 1`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (2);
				CREATE TRIGGER t AFTER UPDATE ON p BEGIN UPDATE c SET p_id = NEW.id WHERE p_id = OLD.id; END`,
		},
		{
			name: "the replaced row keeps its key", statement: `REPLACE INTO p VALUES (1, 'z')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (2)`,
		},
		{
			name: "the replaced row has no child", statement: `REPLACE INTO p VALUES (9, 'c')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (2)`,
		},
		{
			name: "a replaced row whose key another row takes", statement: `UPDATE OR REPLACE p SET id = 1 WHERE id = 2`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1), (3)`,
		},
		{
			name: "REPLACE with an action and no row to act on", statement: `REPLACE INTO p VALUES (1, 'c')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (NULL)`,
		},
		{
			name: "REPLACE in another table than the referenced one", statement: `INSERT INTO log VALUES (1, 'a'); UPDATE p SET u = 'z' WHERE id = 3`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1);
				CREATE TABLE log (id INTEGER PRIMARY KEY ON CONFLICT REPLACE, u TEXT);
				CREATE TRIGGER t AFTER UPDATE ON p BEGIN INSERT OR REPLACE INTO log SELECT id, replace(u, 'a', 'b') FROM p; END`,
		},
		{
			name: "a DELETE in a table declared with REPLACE", statement: `DELETE FROM q WHERE id = 3`,
			schema: parents + `CREATE TABLE q (id INTEGER PRIMARY KEY, u TEXT UNIQUE ON CONFLICT REPLACE); INSERT INTO q SELECT * FROM p;
				CREATE TABLE c (q_id INT REFERENCES q ON DELETE CASCADE); INSERT INTO c VALUES (1)`,
		},
		{
			name: "REPLACE where rows had no parent before", statement: `REPLACE INTO p VALUES (3, 'z')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); PRAGMA foreign_keys = off; INSERT INTO c VALUES (77), (1); PRAGMA foreign_keys = on`,
		},
		{
			name: "a key that is used again later", statement: `UPDATE p SET id = 9 WHERE id = 3; UPDATE p SET id = 3 WHERE id = 2; INSERT INTO c VALUES (3); UPDATE p SET u = 'z' || id`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON UPDATE CASCADE)`,
		},
		{
			name: "an INSERT after a DELETE that REPLACE fires", statement: `REPLACE INTO source VALUES (3)`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1);
				CREATE TABLE source (id INT); CREATE TABLE middle (id INT); INSERT INTO middle VALUES (8);
				CREATE TRIGGER t1 AFTER INSERT ON source BEGIN DELETE FROM middle; END;
				CREATE TRIGGER t2 AFTER DELETE ON middle BEGIN INSERT INTO p VALUES (OLD.id, 'h'); END`,
		},
		{
			name: "a DELETE that REPLACE fires", statement: `REPLACE INTO source VALUES (3)`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1); CREATE TABLE source (id INT);
				CREATE TRIGGER t AFTER INSERT ON source BEGIN DELETE FROM p WHERE id = NEW.id; END`,
		},
		{
			name: "a deferred foreign key with a parent again at the commit", statement: `UPDATE p SET id = 9 WHERE id = 1; UPDATE p SET id = 1 WHERE id = 2`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p DEFERRABLE INITIALLY DEFERRED); INSERT INTO c VALUES (1)`,
		},
		{
			name: "a deferred foreign key of two columns", statement: `DELETE FROM q; INSERT INTO q VALUES (1, 2)`,
			schema: parents + `CREATE TABLE q (a INT, "b c" INT, UNIQUE ("b c", a)); INSERT INTO q VALUES (1, 2);
				CREATE TABLE c (x INT, y INT, CONSTRAINT fk FOREIGN KEY (y, x) REFERENCES q ("b c", a) DEFERRABLE INITIALLY DEFERRED);
				INSERT INTO c VALUES (1, 2)`,
		},
		{
			name: "PRAGMA defer_foreign_keys", statement: `PRAGMA defer_foreign_keys = on; REPLACE INTO p VALUES (7, 'a'); INSERT INTO p VALUES (1, 'q')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1)`,
		},
		{
			name:      "a table that deferred foreign keys reference is created again",
			statement: `DROP TABLE p; CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE); INSERT INTO p VALUES (1, 'x')`,
			schema:    parents + `CREATE TABLE c (p_id INT REFERENCES p DEFERRABLE INITIALLY DEFERRED); INSERT INTO c VALUES (1)`,
		},
		{
			name:      "a deferred foreign key of the table itself",
			statement: `DELETE FROM p WHERE id = 1; INSERT INTO p VALUES (1, NULL)`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, up INT REFERENCES p DEFERRABLE INITIALLY DEFERRED);
				CREATE TABLE c (n INT); INSERT INTO p VALUES (1, NULL), (2, 1)`,
		},
		{
			name: "a temporary table that no table has", statement: `DROP TABLE IF EXISTS temp.p; DROP TABLE IF EXISTS temp.absent`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1)`,
		},
		{
			name: "a database that is not there", statement: `DROP TABLE IF EXISTS absent.p`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1)`,
		},
		{
			name: "temporary tables with a foreign key and no change that needs it",
			statement: `CREATE TEMP TABLE tp (id INTEGER PRIMARY KEY, n INT); CREATE TEMP TABLE tc (tp_id INT REFERENCES tp, n INT);
				INSERT INTO tp VALUES (1, 1); UPDATE tp SET n = 2; UPDATE tc SET n = 2; DELETE FROM tc; ALTER TABLE tc RENAME TO tc2; DROP TABLE tc2; DROP TABLE tp`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1)`,
		},
		{
			name:      "a trigger of the table with the name of a temporary one",
			statement: `CREATE TEMP TABLE source (id INTEGER PRIMARY KEY); REPLACE INTO temp.source VALUES (1); REPLACE INTO source VALUES (1); DROP TABLE temp.source`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1);
				CREATE TABLE source (id INT); CREATE TRIGGER t AFTER INSERT ON source BEGIN UPDATE p SET u = 'b' WHERE id = 2; END`,
		},
		{
			name: "a temporary trigger that changes no child row", statement: `DELETE FROM p WHERE id = 3`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1); CREATE TABLE log (id INT);
				CREATE TEMP TRIGGER t AFTER DELETE ON main.p BEGIN INSERT INTO log VALUES (OLD.id); UPDATE p SET u = 'z' WHERE id = 2; END`,
		},
		{
			name: "a temporary trigger that adds a child row and changes a temporary table", statement: `DELETE FROM p WHERE id = 3`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1); CREATE TABLE source (id INT);
				CREATE TRIGGER s AFTER INSERT ON source BEGIN INSERT INTO c VALUES (NEW.id); END; CREATE TEMP TABLE c (p_id INT);
				CREATE TEMP TRIGGER t AFTER DELETE ON main.p BEGIN DELETE FROM c; INSERT INTO source VALUES (2); END`,
		},
		{
			name: "a temporary trigger that changes child rows with no change of the key", statement: `UPDATE p SET u = 'z' WHERE id = 1`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON UPDATE CASCADE); INSERT INTO c VALUES (1);
				CREATE TEMP TRIGGER t AFTER UPDATE ON main.p BEGIN UPDATE c SET p_id = 2; END`,
		},
		{
			name: "temporary tables without a foreign key", statement: `CREATE TEMP TABLE kept AS SELECT id FROM p; DELETE FROM kept WHERE id = 1; DROP TABLE kept`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1)`,
		},
		{
			name: "NULL keys", statement: `UPDATE p SET u = NULL WHERE id = 3`,
			schema: parents + `CREATE TABLE c (p_u TEXT REFERENCES p (u) ON UPDATE CASCADE); INSERT INTO c VALUES (NULL), ('a')`,
		},
		{
			name:      "a key that is used again before another one changes",
			statement: `UPDATE p SET id = 9 WHERE id = 3; UPDATE p SET id = 3 WHERE id = 2; INSERT INTO c VALUES (3); UPDATE p SET id = 10 WHERE id = 9`,
			schema:    parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE ON UPDATE CASCADE)`,
		},
		{
			name: "a trigger removes the rows ahead of the action", statement: `DELETE FROM p WHERE id = 1`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE RESTRICT); INSERT INTO c VALUES (1), (2);
				CREATE TRIGGER t BEFORE DELETE ON p BEGIN DELETE FROM c WHERE p_id = OLD.id; END`,
		},
		{
			name: "whole table that references itself and has a trigger for another statement", statement: `DELETE FROM p`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, up INT REFERENCES p ON DELETE CASCADE, n INT);
				CREATE TRIGGER t AFTER UPDATE ON p BEGIN UPDATE p SET n = 1 WHERE id = NEW.id; END;
				CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO p VALUES (1, NULL, 0), (2, 1, 0), (3, 2, 0)`,
		},
		{
			name: "RESTRICT under PRAGMA defer_foreign_keys",
			statement: `PRAGMA defer_foreign_keys = on; UPDATE p SET id = 5 WHERE id = 1; UPDATE c SET p_id = 5 WHERE p_id = 1;
				DELETE FROM p WHERE id = 2; INSERT INTO p VALUES (2, 'again')`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE RESTRICT ON UPDATE RESTRICT); INSERT INTO c VALUES (1), (2)`,
		},
		{
			name: "REPLACE that fires a trigger which changes no key", statement: `INSERT OR REPLACE INTO c (rowid, p_id) VALUES (1, 2)`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE, n INT DEFAULT 0); INSERT INTO p (id, u) VALUES (1, 'a'), (2, 'b');
				CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1);
				CREATE TRIGGER t AFTER INSERT ON c BEGIN UPDATE p SET (n) = (n + 1) WHERE id = NEW.p_id; END`,
		},
		{
			name: "a temporary table with the name of the parent",
			statement: `CREATE TEMP TABLE p (id INTEGER PRIMARY KEY); REPLACE INTO temp.p VALUES (1); DELETE FROM p; DROP TABLE temp.p;
				CREATE TEMP TABLE p (id INTEGER PRIMARY KEY); DROP TABLE p; UPDATE main.p SET id = 9 WHERE id = 3`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1)`,
		},
		{
			name: "a parent without its index and no change of the key", statement: `DROP INDEX pu; UPDATE p SET n = 'x'; INSERT INTO p VALUES (3, 'c', 'z'); CREATE UNIQUE INDEX pu ON p (u)`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT, n TEXT); CREATE UNIQUE INDEX pu ON p (u); INSERT INTO p VALUES (1, 'a', 'y'), (2, 'b', 'y');
				CREATE TABLE c (p_u TEXT REFERENCES p (u) ON UPDATE CASCADE); INSERT INTO c VALUES ('a')`,
		},
		{
			name: "a new parent", statement: `INSERT INTO p VALUES (4, 'd') ON CONFLICT DO NOTHING`,
			schema: parents + `CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE); INSERT INTO c VALUES (1)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			enforced := openRebuildDB(t)
			execSQL(t, enforced, test.schema)
			execSQL(t, enforced, `BEGIN; `+test.statement+`; COMMIT`)
			db := openRebuildDB(t)
			execSQL(t, db, test.schema)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, []string{test.statement, pragmaOff, pragmaOn}), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)

			for _, content := range []string{`SELECT group_concat(id) FROM (SELECT id FROM p ORDER BY id)`, `SELECT count(*) || ':' || total(rowid) FROM c`} {
				c.Assert(scalar(t, db, content), qt.Equals, scalar(t, enforced, content))
			}
			c.Assert(scalar(t, db, guardObjects), qt.Equals, "0")
		})
	}
}

// TestTransactionTakesAChildAheadOfItsParent_HappyPath adds a child row before
// its parent. SQLite allows that only for a deferred foreign key. Here every
// row has its parent at the commit, and what an earlier statement removed does
// not count against a later one.
func TestTransactionTakesAChildAheadOfItsParent_HappyPath(t *testing.T) {
	for name, statement := range map[string]string{
		"alone":                `INSERT INTO c VALUES (9); INSERT INTO p VALUES (9, 'q')`,
		"after a replaced row": `REPLACE INTO p VALUES (3, 'z'); INSERT INTO c VALUES (9); INSERT INTO p VALUES (9, 'q')`,
		"with a removed key":   `INSERT INTO p VALUES (9, 'i'); DELETE FROM p WHERE id = 9; INSERT INTO c VALUES (9); DELETE FROM p WHERE id = 3; INSERT INTO p VALUES (9, 'q')`,
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE); INSERT INTO p VALUES (1, 'a'), (3, 'c');
				CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO c VALUES (1);`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, []string{statement, pragmaOff, pragmaOn}), qt.IsNil)

			c.Assert(tx.Commit(), qt.IsNil)
			c.Assert(scalar(t, db, `SELECT group_concat(p_id) FROM c`), qt.Equals, "1,9")
			c.Assert(scalar(t, db, `SELECT count(*) FROM pragma_foreign_key_check`), qt.Equals, "0")
		})
	}
}

// TestTransactionRefusesWhatATriggerHides_FailurePath removes or changes a key
// whose rows an action reaches in SQLite before something else in the same
// statement deletes or moves them. At the end of the statement no row holds the
// key, and the rows differ from the ones SQLite leaves.
func TestTransactionRefusesWhatATriggerHides_FailurePath(t *testing.T) {
	tests := []struct{ name, reference, trigger, statement string }{
		{
			name: "a trigger deletes rows that SQLite keeps with NULL", reference: `ON DELETE SET NULL`, statement: `DELETE FROM p WHERE id = 1`,
			trigger: `AFTER DELETE ON p BEGIN DELETE FROM c WHERE p_id = OLD.id; END`,
		},
		{
			name: "a trigger keeps rows that SQLite deletes", reference: `ON DELETE CASCADE`, statement: `DELETE FROM p WHERE id = 1`,
			trigger: `AFTER DELETE ON p BEGIN UPDATE c SET p_id = 2 WHERE p_id = OLD.id; END`,
		},
		{
			name: "a trigger deletes rows that SQLite moves", reference: `ON UPDATE CASCADE`, statement: `UPDATE p SET id = 9 WHERE id = 1`,
			trigger: `AFTER UPDATE ON p BEGIN DELETE FROM c WHERE p_id = OLD.id; END`,
		},
		{
			name: "a trigger deletes rows for which SQLite refuses", reference: `ON DELETE RESTRICT`, statement: `DELETE FROM p WHERE id = 1`,
			trigger: `AFTER DELETE ON p BEGIN DELETE FROM c WHERE p_id = OLD.id; END`,
		},
		{
			name: "a trigger of a later row", reference: `ON DELETE SET NULL`, statement: `DELETE FROM p WHERE id < 3`,
			trigger: `BEFORE DELETE ON p BEGIN DELETE FROM c WHERE p_id < OLD.id; END`,
		},
		{
			name: "the next statement of a trigger", reference: `ON DELETE SET NULL`, statement: `INSERT INTO source (id) VALUES (1)`,
			trigger: `AFTER INSERT ON source BEGIN DELETE FROM p WHERE id = NEW.id; DELETE FROM c WHERE p_id = NEW.id; END`,
		},
		{
			name: "the statement that fires the trigger", reference: `ON DELETE CASCADE`, statement: `UPDATE c SET p_id = 3`,
			trigger: `BEFORE UPDATE ON c WHEN OLD.p_id = 1 BEGIN DELETE FROM p WHERE id = 1; END`,
		},
		{
			name: "a column with the name begin", reference: `ON DELETE SET NULL`, statement: `UPDATE source SET begin = 1`,
			trigger: `AFTER UPDATE ON source WHEN NEW.begin = 1 BEGIN DELETE FROM p WHERE id = NEW.begin; DELETE FROM c WHERE p_id = NEW.begin; END`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2), (3);
				CREATE TABLE source (id INT, begin INT); INSERT INTO source VALUES (7, NULL);
				CREATE TABLE c (p_id INT REFERENCES p `+test.reference+`); INSERT INTO c VALUES (1);
				CREATE TRIGGER t `+test.trigger)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{test.statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the statement removes or changes a key that other rows still hold: 1 row\(s\) of c reference p; .*SQL: `+
				regexp.QuoteMeta(test.statement))
			c.Assert(tx.Rollback(), qt.IsNil)
			c.Assert(scalar(t, db, `SELECT group_concat(p_id) FROM c`), qt.Equals, "1")
			c.Assert(scalar(t, db, guardObjects), qt.Equals, "0")
		})
	}
}

// TestTransactionRefusesARowOfTheSameTable_FailurePath deletes a row that
// another row of its table references, where the rows at the end of the
// statement do not tell what SQLite does.
func TestTransactionRefusesARowOfTheSameTable_FailurePath(t *testing.T) {
	tests := []struct{ name, reference, trigger, statement string }{
		{
			name: "RESTRICT does not wait for the child row", reference: `ON DELETE RESTRICT`, statement: `DELETE FROM p WHERE id < 3`,
			trigger: `AFTER INSERT ON p BEGIN SELECT 1; END`,
		},
		{
			name: "a trigger moves a row that SQLite sets to NULL", reference: `ON DELETE SET NULL`, statement: `DELETE FROM p WHERE id = 1`,
			trigger: `AFTER DELETE ON p BEGIN UPDATE p SET up = 3 WHERE up = OLD.id; END`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, up INT REFERENCES p `+test.reference+`);
				INSERT INTO p VALUES (1, NULL), (2, 1), (3, NULL); CREATE TRIGGER t `+test.trigger)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{test.statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the statement removes or changes a key .*: 1 row\(s\) of p reference p; .*`)
		})
	}
}

// TestTransactionRefusesAKeyWithoutAnIndex_FailurePath writes the tables of a
// foreign key while the unique index over the referenced column is gone. The
// index is back at the commit, so the check there sees nothing wrong.
func TestTransactionRefusesAKeyWithoutAnIndex_FailurePath(t *testing.T) {
	for _, statement := range []string{
		`UPDATE p SET n = 'x', (code) = (SELECT CASE code WHEN 'a' THEN 'b' ELSE 'a' END)`,
		`DELETE FROM p WHERE id = 1`,
		`REPLACE INTO p VALUES (1, 'c', 'y')`,
		`INSERT INTO p VALUES (1, 'c', 'y') ON CONFLICT (id) DO UPDATE SET n = excluded.n, code = excluded.code`,
		`INSERT INTO c VALUES ('b')`,
		`UPDATE c SET p_code = 'b'`,
		`INSERT INTO source VALUES (1)`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, code TEXT, n TEXT); CREATE UNIQUE INDEX pc ON p (code);
				INSERT INTO p VALUES (1, 'a', 'y'), (2, 'b', 'y');
				CREATE TABLE c (p_code TEXT REFERENCES p (code) ON UPDATE CASCADE); INSERT INTO c VALUES ('a');
				CREATE TABLE source (id INT); CREATE TRIGGER t AFTER INSERT ON source BEGIN DELETE FROM p WHERE id = NEW.id; END`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{`DROP INDEX pc`, statement, `CREATE UNIQUE INDEX pc ON p (code)`, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `sqlite: foreign key mismatch - "c" referencing "p": `+
				`create the unique key over the columns that the foreign key references first\nSQL: `+regexp.QuoteMeta(statement))
		})
	}
}

// TestTransactionRefusesAnIndexOfAnotherCollation_FailurePath references a
// column through an index that compares it in another way. SQLite takes no such
// index for a foreign key, and no pragma tells that.
func TestTransactionRefusesAnIndexOfAnotherCollation_FailurePath(t *testing.T) {
	for _, statement := range []string{`DELETE FROM p WHERE code = 'a'`, `UPDATE p SET code = 'b'`, `INSERT INTO c VALUES ('A')`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (code TEXT); CREATE UNIQUE INDEX pc ON p (code COLLATE NOCASE); INSERT INTO p VALUES ('a');
				CREATE TABLE c (p_code TEXT REFERENCES p (code))`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: foreign key mismatch - "c" referencing "p": .*`)
		})
	}
}

// TestTransactionRefusesAChildWithoutTheParentTable_FailurePath writes a table
// before the one it references exists. SQLite takes the definition and refuses
// every write.
func TestTransactionRefusesAChildWithoutTheParentTable_FailurePath(t *testing.T) {
	for _, statement := range []string{`INSERT INTO c VALUES (1)`, `DELETE FROM c`, `UPDATE c SET p_id = 2`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{`CREATE TABLE c (p_id INT REFERENCES p)`, statement, `CREATE TABLE p (id INTEGER PRIMARY KEY)`, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `sqlite: no such table: p, which a foreign key of c references: create it first\nSQL: `+regexp.QuoteMeta(statement))
		})
	}
}

// TestTransactionRefusesTablesOfAnotherSchema_FailurePath changes tables with a
// foreign key that only this connection has, where nothing runs its action.
func TestTransactionRefusesTablesOfAnotherSchema_FailurePath(t *testing.T) {
	const attach = `ATTACH ':memory:' AS other; CREATE TABLE other.op (id INTEGER PRIMARY KEY);
		CREATE TABLE other.oc (op_id INT REFERENCES op ON DELETE CASCADE); CREATE TABLE other.feed (id INT);
		CREATE TRIGGER other.ot AFTER INSERT ON feed BEGIN DELETE FROM op WHERE id = NEW.id; END;`
	tests := []struct{ name, setup, statement, wantErr string }{
		{name: "the parent", statement: `DELETE FROM tp WHERE id = 1`, wantErr: `sqlite: the statement changes "temp"\."tp", and the foreign key of tc that references tp is not checked: `},
		{name: "the child", statement: `INSERT INTO tc VALUES (7)`, wantErr: `sqlite: the statement changes "temp"\."tc", and `},
		{name: "through a trigger", statement: `INSERT INTO source VALUES (1)`, wantErr: `sqlite: the statement changes "temp"\."tp", and `},
		{name: "a replaced parent", statement: `UPDATE OR REPLACE tp SET n = 1`, wantErr: `sqlite: the statement changes "temp"\."tp", and `},
		{name: "a parent that a new one replaces", statement: `INSERT INTO tp VALUES (9, 1)`, wantErr: `sqlite: the statement changes "temp"\."tp", and `},
		{name: "a dropped parent", statement: `DROP TABLE temp.tp`, wantErr: `sqlite: the statement drops a table that other rows reference: 2 row\(s\) of tc reference tp; `},
		{name: "an attached database", setup: attach, statement: `DELETE FROM other.op`, wantErr: `sqlite: the statement changes "other"\."op", and `},
		{name: "an attached database without its name", setup: attach, statement: `DELETE FROM op`, wantErr: `sqlite: the statement changes "other"\."op", and `},
		{name: "a trigger of an attached database", setup: attach, statement: `INSERT INTO other.feed VALUES (1)`, wantErr: `sqlite: the statement changes "other"\."op", and `},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			db.SetMaxOpenConns(1)
			execSQL(t, db, `CREATE TABLE source (id INT); CREATE TEMP TABLE tp (id INTEGER PRIMARY KEY, n INT UNIQUE ON CONFLICT REPLACE);
				CREATE TEMP TABLE tc (tp_id INT REFERENCES tp ON DELETE CASCADE); INSERT INTO tp (id) VALUES (1), (2); INSERT INTO tc VALUES (1), (2);
				CREATE TEMP TRIGGER t AFTER INSERT ON main.source BEGIN DELETE FROM tp WHERE id = NEW.id; END; `+test.setup)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{test.statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)`+test.wantErr+`.*SQL: `+regexp.QuoteMeta(test.statement))
			c.Assert(tx.Rollback(), qt.IsNil)
			c.Assert(scalar(t, db, `SELECT count(*) FROM tp`), qt.Equals, "2")
		})
	}
}

// TestFailedStatementKeepsTheTransactionFromCommitting commits after a
// statement with OR FAIL, which keeps the rows it changed before it failed.
func TestFailedStatementKeepsTheTransactionFromCommitting(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (2), (3), (4);
		CREATE TABLE c (p_id INT REFERENCES p ON UPDATE CASCADE); INSERT INTO c VALUES (2)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
	failed := executeAll(t, tx, []string{`UPDATE OR FAIL p SET id = CASE id WHEN 4 THEN 1 ELSE id - 1 END`})
	c.Assert(failed, qt.ErrorMatches, `(?s).*UNIQUE constraint failed: p\.id.*`)

	err := tx.Commit()

	c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the transaction holds the changes of a refused statement: .*: 1 row\(s\) of c reference p; .*`)
}

// TestRefusedStatementKeepsTheTransactionFromCommitting commits after a
// statement was refused. The statement ran, so its changes are in the
// transaction, where SQLite would have undone them.
func TestRefusedStatementKeepsTheTransactionFromCommitting(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (2), (3);
		CREATE TABLE c (p_id INT REFERENCES p ON UPDATE CASCADE); INSERT INTO c VALUES (2)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
	refused := executeAll(t, tx, []string{`UPDATE p SET id = id - 1`})
	c.Assert(refused, qt.ErrorMatches, `(?s)sqlite: the statement removes or changes a key .*`)

	err := tx.Commit()

	c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the transaction holds the changes of a refused statement: sqlite: the statement removes .*`)
	c.Assert(tx.Rollback(), qt.IsNil)
	c.Assert(scalar(t, db, `SELECT group_concat(id) FROM p`), qt.Equals, "2,3")
}

// TestGuardKeepsTheCountOfChanges reads what SQLite counts for the statement
// before, which every statement of the guard could replace.
func TestGuardKeepsTheCountOfChanges(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE); INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c');
		CREATE TABLE c (p_u TEXT REFERENCES p (u)); INSERT INTO c VALUES ('a'); CREATE TABLE log (n INT, id INTEGER PRIMARY KEY)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	c.Assert(executeAll(t, tx, []string{
		`UPDATE p SET u = CASE id WHEN 3 THEN 'z' ELSE u END`, `INSERT INTO log (n) SELECT changes()`,
		`DELETE FROM p WHERE id > 1`, `CREATE TABLE seen AS SELECT changes() AS n`,
		`INSERT INTO log (n) SELECT last_insert_rowid()`, pragmaOff, pragmaOn,
	}), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT group_concat(n) FROM (SELECT n FROM log ORDER BY id)`), qt.Equals, "3,1")
	c.Assert(scalar(t, db, `SELECT n FROM seen`), qt.Equals, "2")
}

// TestTransactionRefusesAReplacedParent_FailurePath deletes a parent through
// the conflict clause of a statement, a table or a trigger. SQLite runs no
// delete trigger for such a row, and a later statement gives its key to
// another one.
func TestTransactionRefusesAReplacedParent_FailurePath(t *testing.T) {
	const parents = `INSERT INTO p VALUES (1, 'a'), (2, 'b');`
	tests := []struct{ name, schema, statement string }{
		{
			name: "clause of the statement", statement: `INSERT OR REPLACE INTO p VALUES (3, 'a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE);` + parents,
		},
		{
			name: "clause of the statement after one without it", statement: `UPDATE p SET id = 7 WHERE id = 2; REPLACE INTO p VALUES (3, 'a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE);` + parents,
		},
		{
			name: "clause of the table", statement: `INSERT INTO p VALUES (3, 'a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE ON CONFLICT REPLACE);` + parents,
		},
		{
			name: "clause of the table under a pragma", statement: `PRAGMA case_sensitive_like = on; INSERT INTO p VALUES (3, 'a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE ON CONFLICT REPLACE);` + parents,
		},
		{
			name: "clause of the table and a default", statement: `INSERT OR REPLACE INTO p VALUES (3, NULL)`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT NOT NULL DEFAULT 'a' UNIQUE);` + parents,
		},
		{
			name: "clause of a trigger", statement: `INSERT INTO source VALUES ('a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE);` + parents + `
				CREATE TABLE source (u TEXT);
				CREATE TRIGGER t AFTER INSERT ON source BEGIN REPLACE INTO p VALUES (3, NEW.u); END`,
		},
		{
			name: "clause of the statement that fires a trigger", statement: `INSERT OR REPLACE INTO source VALUES ('a')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT UNIQUE);` + parents + `
				CREATE TABLE source (u TEXT);
				CREATE TRIGGER t AFTER INSERT ON source BEGIN INSERT INTO p VALUES (3, NEW.u); END`,
		},
		{
			name: "index over an expression", statement: `REPLACE INTO p VALUES (3, 'A')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT); CREATE UNIQUE INDEX pu ON p (lower(u));` + parents,
		},
		{
			name: "index without regard to case", statement: `REPLACE INTO p VALUES (3, 'A')`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT); CREATE UNIQUE INDEX pu ON p (u COLLATE NOCASE);` + parents,
		},
		{
			name: "UPDATE of a column inside an expression", statement: `UPDATE OR REPLACE p SET u = 'A' WHERE id = 2`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT); CREATE UNIQUE INDEX pu ON p (lower(u));` + parents,
		},
		{
			name: "UPDATE of a column that a generated one reads", statement: `UPDATE OR REPLACE p SET u = 'A' WHERE id = 2`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT, low TEXT AS (lower(u)) UNIQUE); INSERT INTO p (id, u) VALUES (1, 'a'), (2, 'b');`,
		},
		{
			name: "UPDATE of a column in the condition of an index", statement: `UPDATE OR REPLACE p SET n = 1 WHERE id = 2`,
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY, u TEXT, n INT); CREATE UNIQUE INDEX pu ON p (u) WHERE n = 1;
				INSERT INTO p VALUES (1, 'a', 1), (2, 'a', 0);`,
		},
	}
	for _, test := range tests {
		t.Run(test.name+" with an action", func(t *testing.T) {
			checkReplacedParentRefused(t, test.schema, `REFERENCES p ON DELETE CASCADE`, test.statement,
				`(?s)sqlite: REPLACE can delete a row that other rows reference: 1 row\(s\) of c reference p; .*SQL: (INSERT|REPLACE|UPDATE OR REPLACE) .*`)
		})
		t.Run(test.name+" without an action", func(t *testing.T) {
			checkReplacedParentRefused(t, test.schema, `REFERENCES p`, test.statement,
				`(?s)sqlite: the statement removes or changes a key .*: 1 row\(s\) of c reference p; .*SQL: (INSERT|REPLACE|UPDATE OR REPLACE) .*`)
		})
	}
}

func checkReplacedParentRefused(t *testing.T, schema, reference, statement, wantErr string) {
	t.Helper()
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, schema+`; CREATE TABLE c (p_id INT `+reference+`); INSERT INTO c VALUES (1)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	err := executeAll(t, tx, []string{statement, `UPDATE p SET id = 1 WHERE id = 2`, pragmaOff, pragmaOn})

	c.Assert(err, qt.ErrorMatches, wantErr)
	c.Assert(tx.Rollback(), qt.IsNil)
	c.Assert(scalar(t, db, `SELECT group_concat(id) FROM p`), qt.Equals, "1,2")
	c.Assert(scalar(t, db, guardObjects), qt.Equals, "0")
}

// TestTransactionRefusesToReplaceTheKeyOfAnotherRow_FailurePath gives a parent
// the key of another one, which REPLACE deletes. Every child row has a parent
// after it, and SQLite would have deleted the child row.
func TestTransactionRefusesToReplaceTheKeyOfAnotherRow_FailurePath(t *testing.T) {
	for name, key := range map[string]string{
		`UPDATE OR REPLACE p SET id = 1 WHERE id = 2`: `INTEGER PRIMARY KEY`,
		`UPDATE p SET id = 1 WHERE id = 2`:            `INT UNIQUE ON CONFLICT REPLACE`,
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id `+key+`); INSERT INTO p VALUES (1), (2);
				CREATE TABLE c (p_id INT REFERENCES p (id) ON DELETE CASCADE); INSERT INTO c VALUES (1)`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{name, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `(?s)sqlite: REPLACE can delete a row that other rows reference: 1 row\(s\) of c reference p; .*`)
		})
	}
}

// TestTransactionRefusesALateMissingParent_FailurePath leaves a row of a
// deferred foreign key without a parent until the commit.
func TestTransactionRefusesALateMissingParent_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2);
		CREATE TABLE c (p_id INT REFERENCES p DEFERRABLE INITIALLY DEFERRED); INSERT INTO c VALUES (1)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))
	c.Assert(executeAll(t, tx, []string{`DELETE FROM p WHERE id = 1`, pragmaOff, pragmaOn}), qt.IsNil)

	err := tx.Commit()

	c.Assert(err, qt.ErrorMatches, `sqlite: the transaction leaves rows that violate a foreign key: 1 row\(s\) of c violate the foreign key to p`)
}

// TestTransactionRunsADeferredActionAtOnce_FailurePath removes a parent
// whose foreign key is deferred and has an action, which SQLite does not defer.
func TestTransactionRunsADeferredActionAtOnce_FailurePath(t *testing.T) {
	for _, statement := range []string{`DELETE FROM p WHERE id = 1`, `REPLACE INTO p VALUES (1)`, `DROP TABLE p`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY); INSERT INTO p VALUES (1), (2);
				CREATE TABLE c (p_id INT REFERENCES p ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED); INSERT INTO c VALUES (1)`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{statement})

			c.Assert(err, qt.ErrorMatches, `(?s).*: 1 row\(s\) of c reference p; .*SQL: `+regexp.QuoteMeta(statement))
		})
	}
}

// TestTransactionRenamesAReferencedTable covers a rename under
// legacy_alter_table. SQLite writes the new name into the foreign keys only
// when it enforces them, which the transaction does not.
func TestTransactionRenamesAReferencedTable(t *testing.T) {
	const legacyOn, legacyOff = `PRAGMA legacy_alter_table = on`, `PRAGMA legacy_alter_table = off`
	const schema = `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p_id INT REFERENCES p); CREATE TABLE other (id INT)`
	t.Run("refused with the setting on", func(t *testing.T) {
		c := qt.New(t)
		db := openRebuildDB(t)
		execSQL(t, db, schema)
		tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

		err := executeAll(t, tx, []string{legacyOn, `ALTER TABLE p RENAME TO q`, legacyOff, pragmaOff, pragmaOn})

		c.Assert(err, qt.ErrorMatches, `(?s)sqlite: the statement renames a table while PRAGMA legacy_alter_table is on, `+
			`and the foreign key of c would keep the old name: .*SQL: ALTER TABLE p RENAME TO q`)
	})
	for name, statements := range map[string][]string{
		"with the setting off":          {`ALTER TABLE p RENAME TO q`, pragmaOff, pragmaOn},
		"a table that no key names":     {legacyOn, `ALTER TABLE other RENAME TO q`, legacyOff, pragmaOff, pragmaOn},
		"inside the pair of the pragma": {pragmaOff, legacyOn, `ALTER TABLE p RENAME TO q`, `CREATE TABLE p (id INTEGER PRIMARY KEY)`, legacyOff, pragmaOn},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, schema)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, statements), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)

			c.Assert(scalar(t, db, `SELECT count(*) FROM q`), qt.Equals, "0")
			c.Assert(scalar(t, db, `SELECT count(*) FROM pragma_foreign_key_list('c') AS k JOIN sqlite_schema AS s ON s.name = k."table"`), qt.Equals, "1")
		})
	}
}

// TestTransactionReadsEveryStatementOfAText_FailurePath hands over several
// statements as one text, as a file with a delimiter of its own does.
func TestTransactionReadsEveryStatementOfAText_FailurePath(t *testing.T) {
	for _, text := range []string{
		`CREATE TABLE other (id INTEGER); UPDATE parent SET id = 9 WHERE id = 1; UPDATE parent SET id = 1 WHERE id = 2;`,
		`PRAGMA foreign_keys = off; UPDATE child SET id = id; PRAGMA foreign_keys = on; UPDATE parent SET id = 9 WHERE id = 1`,
	} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedKeys(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{text})

			c.Assert(err, qt.ErrorMatches, `(?s).*1 row\(s\) of child reference parent;.*SQL: UPDATE parent SET id = 9 WHERE id = 1`)
		})
	}
}

// TestTransactionDropsAReferencedTable_FailurePath drops a table ahead of the
// pragma pair. SQLite would run the actions of the foreign keys first, and
// here the referencing rows would keep a key without a table.
func TestTransactionDropsAReferencedTable_FailurePath(t *testing.T) {
	for _, statement := range []string{`DROP TABLE parent`, `DROP TABLE IF EXISTS "main"."Parent"`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedKeys(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{statement, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `sqlite: the statement drops a table that other rows reference: 4 row\(s\) of child reference parent; `+
				`to rebuild the table, put the whole rebuild between PRAGMA foreign_keys = off and PRAGMA foreign_keys = on; `+
				`to remove it, delete those rows or their foreign key first\nSQL: `+regexp.QuoteMeta(statement))
			c.Assert(tx.Rollback(), qt.IsNil)
			c.Assert(scalar(t, db, childKeys), qt.Equals, seededKeys)
		})
	}
}

// TestTransactionDropsATable_HappyPath drops tables whose rows nothing holds.
func TestTransactionDropsATable_HappyPath(t *testing.T) {
	for name, statements := range map[string][]string{
		"the referencing table first": {`DROP TABLE child`, `DROP TABLE parent`},
		"the referencing rows first":  {`DELETE FROM child`, `DROP TABLE parent`},
		"a missing table":             {`DROP TABLE IF EXISTS missing`},
		"a table that holds its own parent": {
			`CREATE TABLE tree (id INTEGER PRIMARY KEY, up INT REFERENCES tree)`, `INSERT INTO tree VALUES (1, NULL), (2, 1)`, `DROP TABLE tree`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedKeys(t, db)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			c.Assert(executeAll(t, tx, append(statements, pragmaOff, pragmaOn)), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)
		})
	}
}

// TestGuardLeavesTheSchemaAlone reads the schema where another reader could:
// in a statement of the transaction, between two files, and after the commit.
func TestGuardLeavesTheSchemaAlone(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedReferencedKeys(t, db)
	writer := sqlite.NewSQLiteWriter(db, "")
	tx := beginRebuild(t, writer)
	resetter := tx.(interface {
		ResetSessionSettings(ctx context.Context) error
	})

	c.Assert(executeAll(t, tx, []string{
		`UPDATE parent SET a = 'new'`, `CREATE TABLE seen AS SELECT name FROM sqlite_schema WHERE name LIKE '%guard%'`,
		`UPDATE parent SET a = 'newer'`,
	}), qt.IsNil)
	c.Assert(resetter.ResetSessionSettings(boundedContext(t)), qt.IsNil)
	c.Assert(executeAll(t, tx, []string{
		`CREATE TABLE seen_later AS SELECT name FROM sqlite_schema WHERE name LIKE '%guard%'`, `UPDATE parent SET a = 'newest'`,
	}), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT (SELECT count(*) FROM seen) + (SELECT count(*) FROM seen_later)`), qt.Equals, "0")
	c.Assert(scalar(t, db, guardObjects), qt.Equals, "0")
}

// TestTransactionFollowsTriggers_FailurePath removes a parent row through
// triggers: one that fires another, and ones that write the name of the parent
// in another case and with a quote inside.
func TestTransactionFollowsTriggers_FailurePath(t *testing.T) {
	tests := []struct{ name, schema string }{
		{
			name: "a trigger that fires another",
			schema: `CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE middle (id INT);
				CREATE TRIGGER t1 AFTER INSERT ON source BEGIN INSERT INTO middle VALUES (NEW.id); END;
				CREATE TRIGGER t2 AFTER INSERT ON middle BEGIN DELETE FROM p WHERE id = NEW.id; END;
				CREATE TABLE c (p_id INT REFERENCES p); INSERT INTO p VALUES (1), (2)`,
		},
		{
			name: "a name in another case",
			schema: `CREATE TABLE Parent (id INTEGER PRIMARY KEY);
				CREATE TRIGGER t1 AFTER INSERT ON source BEGIN DELETE FROM pARENT WHERE id = NEW.id; END;
				CREATE TABLE c (p_id INT REFERENCES PARENT); INSERT INTO parent VALUES (1), (2)`,
		},
		{
			name: "a name with a quote",
			schema: `CREATE TABLE "p""q" (id INTEGER PRIMARY KEY);
				CREATE TRIGGER t1 AFTER INSERT ON source BEGIN DELETE FROM "p""q" WHERE id = NEW.id; END;
				CREATE TABLE c (p_id INT REFERENCES "p""q"); INSERT INTO "p""q" VALUES (1), (2)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			execSQL(t, db, `CREATE TABLE source (id INT); `+test.schema+`; INSERT INTO c VALUES (1)`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{`INSERT INTO source VALUES (2)`, `INSERT INTO source VALUES (1)`})

			c.Assert(err, qt.ErrorMatches, `(?s).*: 1 row\(s\) of c reference .*SQL: INSERT INTO source VALUES \(1\)`)
		})
	}
}

// TestTransactionFollowsATemporaryTrigger_FailurePath deletes a parent through
// a trigger that only this connection has.
func TestTransactionFollowsATemporaryTrigger_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	db.SetMaxOpenConns(1)
	seedReferencedKeys(t, db)
	execSQL(t, db, `CREATE TABLE source (id INTEGER)`)
	execSQL(t, db, `CREATE TEMP TRIGGER t AFTER INSERT ON main.source BEGIN DELETE FROM parent WHERE id = NEW.id; END`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	err := executeAll(t, tx, []string{`INSERT INTO source VALUES (1)`})

	c.Assert(err, qt.ErrorMatches, `(?s).*: 2 row\(s\) of child reference parent;.*SQL: INSERT INTO source VALUES \(1\)`)
}

// TestTransactionRefusesATemporaryTriggerOfTheParent_FailurePath changes the
// child rows in a temporary trigger of the parent. SQLite runs it ahead of
// every trigger of the schema, and behind the action of the foreign key.
func TestTransactionRefusesATemporaryTriggerOfTheParent_FailurePath(t *testing.T) {
	tests := []struct{ name, trigger, statement string }{
		{name: "of a DELETE", trigger: `AFTER DELETE ON main.parent BEGIN UPDATE child SET parent_id = 2 WHERE parent_id = OLD.id; END`, statement: `DELETE FROM parent WHERE id = 1`},
		{name: "of an UPDATE", trigger: `AFTER UPDATE ON main.parent BEGIN DELETE FROM child; END`, statement: `UPDATE parent SET id = 9 WHERE id = 1`},
		{name: "through another trigger", trigger: `AFTER DELETE ON main.parent BEGIN INSERT INTO source VALUES (1); END`, statement: `DELETE FROM parent WHERE id = 1`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			db.SetMaxOpenConns(1)
			seedReferencedKeys(t, db)
			execSQL(t, db, `CREATE TABLE source (id INTEGER); CREATE TRIGGER s AFTER INSERT ON source BEGIN DELETE FROM child; END`)
			tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

			err := executeAll(t, tx, []string{`CREATE TRIGGER temp.t ` + test.trigger, test.statement, `DROP TRIGGER temp.t`, pragmaOff, pragmaOn})

			c.Assert(err, qt.ErrorMatches, `sqlite: a temporary trigger of parent changes the rows of child that reference it before Ptah can look at them: `+
				`drop the trigger first, or run the statement in a transaction without PRAGMA foreign_keys = off\nSQL: `+regexp.QuoteMeta(test.statement))
		})
	}
}

// TestTransactionTakesANeighborOfAKeyWithoutAnIndex_HappyPath changes one of two
// foreign keys between the same tables while the other one has no index.
func TestTransactionTakesANeighborOfAKeyWithoutAnIndex_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	execSQL(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, code TEXT); CREATE UNIQUE INDEX pc ON p (code); INSERT INTO p VALUES (1, 'a'), (2, 'b');
		CREATE TABLE c (p_id INT REFERENCES p (id), code TEXT REFERENCES p (code)); INSERT INTO c VALUES (1, 'a')`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	err := executeAll(t, tx, []string{`DROP INDEX pc`, `UPDATE c SET p_id = 2`, `CREATE UNIQUE INDEX pc ON p (code)`, pragmaOff, pragmaOn})

	c.Assert(err, qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)
	c.Assert(scalar(t, db, `SELECT p_id || code FROM c`), qt.Equals, "2a")
}

// TestTransactionFollowsATriggerPastATemporaryTable_FailurePath deletes a parent
// through a trigger while this connection has a table of the same name. The
// trigger means the table of its own schema.
func TestTransactionFollowsATriggerPastATemporaryTable_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	db.SetMaxOpenConns(1)
	seedReferencedKeys(t, db)
	execSQL(t, db, `CREATE TABLE source (id INTEGER); CREATE TRIGGER t AFTER INSERT ON source BEGIN DELETE FROM parent WHERE id = NEW.id; END;
		CREATE TEMP TABLE parent (id INTEGER)`)
	tx := beginRebuild(t, sqlite.NewSQLiteWriter(db, ""))

	err := executeAll(t, tx, []string{`INSERT INTO source VALUES (1)`})

	c.Assert(err, qt.ErrorMatches, `(?s).*: 2 row\(s\) of child reference parent;.*SQL: INSERT INTO source VALUES \(1\)`)
}
