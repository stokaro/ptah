package lintkit_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintkit"
)

// removedBy writes each table the first statement of sql removes rows from,
// behind the way it removes them.
func removedBy(dialect, sql string) []string {
	statement := written(dialect, sql)[0]
	var removed []string
	for _, rows := range lintkit.RowsRemoved(statement.Words, statement.SourceWords, statement.Canonical) {
		removed = append(removed, string(rows.How)+" "+rows.Table.Normalized)
	}
	return removed
}

func TestRowsRemoved_HappyPath(t *testing.T) {
	for _, test := range []struct {
		dialect, sql string
		want         []string
	}{
		{"postgres", "DELETE FROM users", []string{"delete USERS"}},
		{"postgres", "DELETE FROM ONLY users *", []string{"delete USERS"}},
		{"postgres", "DELETE FROM users WHERE true RETURNING id", []string{"delete USERS"}},
		{"postgres", "DELETE FROM users WHERE ((1 = 1))", []string{"delete USERS"}},
		{"mysql", "DELETE LOW_PRIORITY QUICK IGNORE FROM users", []string{"delete USERS"}},
		{"mysql", "DELETE FROM users WHERE 1 ORDER BY id LIMIT 5", []string{"delete USERS"}},
		{"mysql", "DELETE u.*, o FROM users u JOIN orders o", []string{"delete USERS", "delete ORDERS"}},
		{"mysql", "DELETE FROM u, o USING users AS u JOIN orders o", []string{"delete USERS", "delete ORDERS"}},
		{"sqlserver", "DELETE TOP (10) PERCENT FROM users", []string{"delete USERS"}},
		{"sqlserver", "DELETE TOP (10) users", []string{"delete USERS"}},
		{"sqlserver", "DELETE TOP 10 FROM users", []string{"delete USERS"}},
		{"sqlserver", "DELETE u FROM dbo.users u", []string{"delete DBO.USERS"}},
		{"mysql", "DELETE u FROM orders o, users u", []string{"delete USERS"}},
		{"mysql", "DELETE o FROM users u USE INDEX (i), orders o", []string{"delete ORDERS"}},
		{"sqlserver", "DELETE x FROM users u JOIN orders o ON o.id IN (SELECT x.id FROM old x) JOIN kept x ON 1 = 1", []string{"delete KEPT"}},
		{"sqlserver", "DELETE o OUTPUT deleted.id, deleted.n o FROM orders o", []string{"delete ORDERS"}},
		{"sqlserver", "DELETE a FROM users u CROSS APPLY (SELECT * FROM audit) a", []string{"delete "}},
		{"sqlserver", "DELETE a FROM users u CROSS APPLY dbo.f(u.id) a", []string{"delete "}},
		{"oracle", "DELETE FROM (SELECT * FROM users)", []string{"delete "}},
		{"sqlserver", "DELETE users OUTPUT deleted.id", []string{"delete USERS"}},
		{"clickhouse", "DELETE FROM users WHERE 1 SETTINGS mutations_sync = 1", []string{"delete USERS"}},

		{"postgres", "WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone", []string{"delete USERS"}},
		{"postgres", "WITH RECURSIVE a (n) AS NOT MATERIALIZED (SELECT 1), b AS (DELETE FROM users) SELECT 1", []string{"delete USERS"}},
		{"postgres", "WITH a AS (SELECT 1) SEARCH DEPTH FIRST BY n SET o DELETE FROM users", []string{"delete USERS"}},
		{"postgres", "CREATE TABLE kept AS WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone", []string{"delete USERS"}},
		{"postgres", "COPY (DELETE FROM users RETURNING id) TO STDOUT", []string{"delete USERS"}},
		{"sqlserver", "INSERT INTO kept SELECT id FROM (DELETE users OUTPUT deleted.id) AS gone", []string{"delete USERS"}},
		{"sqlserver", "INSERT INTO kept SELECT id FROM (MERGE users AS t USING s ON 1 = 1 WHEN MATCHED THEN DELETE OUTPUT deleted.id) AS gone",
			[]string{"merge USERS"}},
		{"sqlserver", "WITH chosen AS (SELECT * FROM users) DELETE FROM chosen", []string{"delete USERS"}},
		{"sqlserver", "WITH a AS (SELECT * FROM users), b AS (SELECT * FROM a) DELETE b", []string{"delete USERS"}},
		{"sqlserver", "WITH chosen (id) AS (SELECT id FROM users) DELETE FROM chosen", []string{"delete USERS"}},
		{"sqlserver", "WITH oldest AS (SELECT TOP 5 * FROM users ORDER BY id, n) DELETE oldest", []string{"delete USERS"}},
		{"clickhouse", "WITH (SELECT 1) AS one DELETE FROM users", []string{"delete USERS"}},
		{"sqlserver", "WITH users AS (SELECT * FROM users WHERE id > 5) DELETE users", []string{"delete USERS"}},
		{"sqlserver", "WITH both AS (SELECT * FROM users u JOIN orders o ON 1 = 1) DELETE both", []string{"delete "}},

		{"postgres", "MERGE INTO ONLY users t USING s ON true WHEN MATCHED THEN DELETE", []string{"merge USERS"}},
		{"oracle", "MERGE INTO users t USING s ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET n = 1 DELETE WHERE n = 2", []string{"merge USERS"}},
		{"sqlserver", "MERGE TOP (5) users AS t USING s ON 1 = 1 WHEN MATCHED THEN DELETE", []string{"merge USERS"}},
		{"mariadb", "ALTER IGNORE TABLE users ADD UNIQUE (email)", []string{"duplicates USERS"}},
		{"mariadb", "ALTER IGNORE TABLE users ADD PRIMARY KEY (email)", []string{"duplicates USERS"}},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(removedBy(test.dialect, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// The control: a condition selects the rows, or the words belong to a name, an
// expression or a body that does not run.
func TestRowsRemoved_TakesNothing(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"postgres", "DELETE FROM users WHERE id = 1"},
		{"sqlserver", "DELETE TOP (5) FROM users WHERE id = 1"},
		{"postgres", "SELECT a, b delete FROM users"},
		{"postgres", "EXPLAIN WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone"},
		{"postgres", "CREATE RULE r AS ON UPDATE TO t DO INSTEAD WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone"},
		{"postgres", "DELETE FROM users WHERE (true) AND (id = 1)"},
		{"postgres", "DELETE FROM users WHERE id IN (SELECT id FROM old WHERE true)"},
		{"postgres", "WITH gone AS (DELETE FROM users WHERE id = 1 RETURNING id) SELECT * FROM gone"},
		{"postgres", "SELECT coalesce(delete, 1) FROM users"},
		{"postgres", "SELECT 1, (delete) FROM users"},
		{"postgres", "INSERT INTO users (delete, output) VALUES (1, 2)"},
		{"postgres", "EXPLAIN (DELETE FROM users)"},
		{"postgres", "CREATE RULE r AS ON INSERT TO users DO ALSO (DELETE FROM orders)"},
		{"postgres", "CREATE TABLE t (delete int)"},
		{"postgres", "MERGE INTO users t USING s ON true WHEN MATCHED THEN DO NOTHING"},
		{"postgres", "MERGE INTO users t USING s ON true WHEN MATCHED AND delete THEN UPDATE SET a = 1"},
		{"postgres", "MERGE INTO users t USING (SELECT CASE WHEN a THEN delete END AS n FROM s) s ON true WHEN MATCHED THEN UPDATE SET a = 1"},
		{"oracle", "MERGE INTO users t USING s ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET t.delete = 1 WHERE t.id = 2"},
		{"oracle", "MERGE INTO users t USING s ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET t.n = s.delete WHERE t.id = 2"},
		{"sqlserver", "MERGE users AS t USING s ON t.id = [delete] WHEN MATCHED THEN UPDATE SET a = 1"},
		{"mariadb", "ALTER TABLE users ADD UNIQUE (email)"},
		{"mariadb", "ALTER IGNORE TABLE users ADD COLUMN n int"},
		{"mariadb", "ALTER IGNORE TABLE users DROP PRIMARY KEY"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(removedBy(test.dialect, test.sql), qt.HasLen, 0)
		})
	}
}

// droppedBy writes what each clause of the first statement of sql takes away,
// with the word at the place the clause names it.
func droppedBy(dialect, sql string) []string {
	words := written(dialect, sql)[0].Words
	var dropped []string
	for _, drop := range lintkit.TableDrops(dialect, words) {
		dropped = append(dropped, string(drop.Kind)+": "+append(words, "")[drop.At])
	}
	return dropped
}

func TestTableDrops_HappyPath(t *testing.T) {
	for _, test := range []struct {
		dialect, sql string
		want         []string
	}{
		{"postgres", "ALTER TABLE t DROP COLUMN IF EXISTS a CASCADE", []string{"column: A"}},
		{"postgres", "ALTER TABLE t DROP a, DROP CONSTRAINT IF EXISTS ck", []string{"column: A", "constraint: CK"}},
		{"postgres", "ALTER TABLE t DROP period, DROP index CASCADE", []string{"column: PERIOD", "column: INDEX"}},
		{"postgres", "ALTER TABLE t DROP ttl", []string{"column: TTL"}},
		{"", "ALTER TABLE t DROP ttl", []string{"column: TTL"}},
		{"acme", "ALTER TABLE t DROP index", []string{"column: INDEX"}},
		{"mysql", "ALTER TABLE t DROP PARTITION p0", []string{"partition: P0"}},
		{"mysql", "ALTER TABLE t TRUNCATE PARTITION p0", []string{"partition: P0"}},
		{"mysql", "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE u", []string{"moved rows: EXCHANGE"}},
		{"mysql", "ALTER TABLE t DROP FOREIGN KEY fk, DROP PRIMARY KEY, DROP CHECK ck", []string{"key: FOREIGN", "key: PRIMARY", "key: CHECK"}},
		{"mariadb", "ALTER TABLE t DROP SYSTEM VERSIONING", []string{"history: VERSIONING"}},
		{"oracle", "ALTER TABLE t DROP (a, b)", []string{"column: A", "column: B"}},
		{"oracle", "ALTER TABLE t SET UNUSED (a, b)", []string{"column: A", "column: B"}},
		{"oracle", "ALTER TABLE t SET UNUSED COLUMN a", []string{"column: A"}},
		{"clickhouse", "ALTER TABLE t CLEAR COLUMN IF EXISTS a IN PARTITION 1", []string{"column values: A"}},
		{"clickhouse", "ALTER TABLE t DROP DETACHED PARTITION 1", []string{"partition: PARTITION"}},
		{"clickhouse", "ALTER TABLE t REPLACE PARTITION 1 FROM u", []string{"partition: 1"}},
		{"clickhouse", "ALTER TABLE t MOVE PARTITION 1 TO TABLE u", []string{"moved rows: MOVE"}},
		{"clickhouse", "ALTER TABLE t DELETE WHERE 1", []string{"rows: DELETE"}},
		{"sqlserver", "ALTER TABLE t DROP ck, COLUMN IF EXISTS a, b, CONSTRAINT owner", []string{"constraint: CK", "column: A", "column: B", "constraint: OWNER"}},
		{"sqlserver", "ALTER TABLE t SWITCH TO u", []string{"moved rows: SWITCH"}},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(droppedBy(test.dialect, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// The control: the clause takes no value, or no name follows it.
func TestTableDrops_TakesNothing(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"postgres", "ALTER TABLE t ADD COLUMN drop_me int"},
		{"postgres", "ALTER TABLE t DROP"},
		{"postgres", "ALTER TABLE t DROP COLUMN"},
		{"postgres", "ALTER TABLE t DROP COLUMN IF EXISTS"},
		{"mysql", "ALTER TABLE t DROP INDEX i, DROP KEY k"},
		{"mysql", "ALTER TABLE t TRUNCATE"},
		{"oracle", "ALTER TABLE t DROP UNUSED COLUMNS"},
		{"clickhouse", "ALTER TABLE t DELETE WHERE id = 1"},
		{"clickhouse", "ALTER TABLE t MOVE PARTITION 1 TO DISK 'd'"},
		{"acme", "ALTER TABLE t DROP ttl"},
		{"clickhouse", "ALTER TABLE t ATTACH PARTITION 1 FROM u"},
		{"clickhouse", "ALTER TABLE t MOVE"},
		{"clickhouse", "ALTER TABLE t REPLACE PARTITION 1"},
		{"sqlserver", "ALTER TABLE t DROP PERIOD FOR SYSTEM_TIME"},
		{"sqlserver", "ALTER TABLE t ADD a int, b int"},
		{"sqlserver", "ALTER TABLE t DROP COLUMN"},
		{"postgres", "DROP TABLE t"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(droppedBy(test.dialect, test.sql), qt.HasLen, 0)
		})
	}
}

// ExchangedTable names the second table of an exchange, since it loses rows
// too.
func TestExchangedTable(t *testing.T) {
	for _, test := range []struct{ dialect, sql, want string }{
		{"mysql", "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE app.u WITHOUT VALIDATION", "APP.U"},
		{"postgres", "ALTER TABLE t EXCHANGE PARTITION p0 WITH u", "U"},
		{"mysql", "ALTER TABLE t EXCHANGE PARTITION p0", ""},
		{"postgres", "ALTER TABLE t ADD COLUMN a int WITH TABLE u", ""},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			statement := written(test.dialect, test.sql)[0]
			at := lintkit.ClauseStarts(statement.Words)[0]
			c.Assert(lintkit.ExchangedTable(statement.Words, statement.SourceWords, at).Normalized, qt.Equals, test.want)
		})
	}
}

// protectionsLost names each protection the first statement of sql takes away.
func protectionsLost(dialect, sql string) []string {
	words := written(dialect, sql)[0].Words
	var lost []string
	for name, taken := range map[string]bool{
		"not null": lintkit.DropsNotNull(words), "domain constraint": lintkit.DropsDomainConstraint(words), "identity": lintkit.DropsIdentity(words),
		"storage": lintkit.RemovesStorage(words), "enum value": lintkit.RemovesEnumValue(words), "attribute": lintkit.DropsAttribute(words),
		"row security": lintkit.DisablesRowSecurity(words), "forced row security": lintkit.UnforcesRowSecurity(words),
	} {
		if taken {
			lost = append(lost, name)
		}
	}
	slices.Sort(lost)
	return lost
}

func TestProtections_HappyPath(t *testing.T) {
	for _, test := range []struct{ dialect, sql, want string }{
		{"postgres", "ALTER TABLE t ALTER COLUMN a DROP NOT NULL", "not null"},
		{"postgres", "ALTER TABLE t ADD b int, ALTER a DROP NOT NULL", "not null"},
		{"postgres", "ALTER DOMAIN app.d DROP NOT NULL", "not null"},
		{"postgres", "ALTER DOMAIN d DROP CONSTRAINT ck", "domain constraint"},
		{"postgres", "ALTER TABLE t ALTER COLUMN a DROP IDENTITY IF EXISTS", "identity"},
		{"sqlserver", "ALTER DATABASE d REMOVE FILE f", "storage"},
		{"sqlserver", "ALTER DATABASE d REMOVE FILEGROUP f", "storage"},
		{"postgres", "ALTER TYPE e DROP VALUE 'a'", "enum value"},
		{"postgres", "DELETE FROM pg_enum WHERE enumlabel = 'a'", "enum value"},
		{"postgres", "ALTER TYPE t DROP ATTRIBUTE a", "attribute"},
		{"postgres", "ALTER TABLE t DISABLE ROW LEVEL SECURITY", "row security"},
		{"postgres", "ALTER TABLE t NO FORCE ROW LEVEL SECURITY", "forced row security"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(protectionsLost(test.dialect, test.sql), qt.DeepEquals, []string{test.want})
		})
	}
}

// The control: the same words where they take no protection away, and a
// statement that ends before it says what it takes.
func TestProtections_KeepsThem(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"postgres", "ALTER TABLE t ALTER COLUMN a SET NOT NULL"},
		{"postgres", "ALTER TABLE t ALTER"},
		{"postgres", "ALTER TABLE t ALTER COLUMN"},
		{"postgres", "ALTER TABLE t"},
		{"postgres", "ALTER DOMAIN (d) DROP NOT NULL"},
		{"postgres", "ALTER DOMAIN d ADD CONSTRAINT ck CHECK (value > 0)"},
		{"postgres", "ALTER TABLE t DROP identity"},
		{"postgres", "ALTER TABLE t DROP value"},
		{"postgres", "ALTER VIEW v ALTER COLUMN a DROP NOT NULL"},
		{"postgres", "ALTER VIEW v ALTER COLUMN a DROP IDENTITY"},
		{"postgres", "ALTER VIEW v DISABLE ROW LEVEL SECURITY"},
		{"postgres", "ALTER VIEW v NO FORCE ROW LEVEL SECURITY"},
		{"sqlserver", "ALTER DATABASE d MODIFY FILE f"},
		{"sqlserver", "ALTER DATABASE d REMOVE LOG f"},
		{"sqlserver", "ALTER SERVER ROLE REMOVE FILE f"},
		{"sqlserver", "ALTER DATABASE d REMOVE"},
		{"postgres", "ALTER TYPE e ADD VALUE 'a'"},
		{"postgres", "ALTER TYPE t ADD ATTRIBUTE a int"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(protectionsLost(test.dialect, test.sql), qt.HasLen, 0)
		})
	}
}

// LostObject names what a DROP takes, whatever kind of object follows.
func TestLostObject(t *testing.T) {
	const unknown = "DROP removes a database object, with what it holds or does"
	for _, test := range []struct{ dialect, sql, want string }{
		{"postgres", "DROP SEQUENCE s", lintkit.LostSequence},
		{"postgres", "DROP MATERIALIZED VIEW mv", lintkit.LostMaterializedView},
		{"postgres", "DROP OPERATOR CLASS o USING btree", unknown},
		{"", "DROP THING t", unknown},
		{"clickhouse", "DETACH VIEW v PERMANENTLY", "DETACH ... PERMANENTLY takes the object away from the server until an ATTACH names it"},

		{"postgres", "DROP TABLE t", ""},
		{"postgres", "DROP INDEX i", ""},
		{"clickhouse", "DROP TEMPORARY VIEW v", ""},
		{"spanner", "DROP SEARCH INDEX i", ""},
		{"clickhouse", "DETACH VIEW v", ""},
		{"clickhouse", "DETACH TABLE t PERMANENTLY", ""},
		{"clickhouse", "DETACH VIEW PERMANENTLY", ""},
		{"postgres", "DROP VIEW", ""},
		{"postgres", `DROP "view" v`, ""},
		{"sqlserver", "DROP [view] v", ""},
		{"postgres", "DROP (view) v", ""},
		{"acme", "DROP THING t", ""},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.LostObject(test.dialect, written(test.dialect, test.sql)[0].Words), qt.Equals, test.want)
		})
	}
}

// Only a DETACH with PERMANENTLY takes the object away for good.
func TestDetachedForGood(t *testing.T) {
	for _, test := range []struct {
		sql, kind, name string
		want            bool
	}{
		{"DETACH TABLE t PERMANENTLY", "TABLE", "T", true},
		{"DETACH TABLE IF EXISTS app.t ON CLUSTER c PERMANENTLY SYNC", "TABLE", "APP", true},
		{"DETACH DICTIONARY d PERMANENTLY", "DICTIONARY", "D", true},
		{"DETACH TABLE IF EXISTS app.t SYNC", "", "DETACH", false},
		{"ALTER TABLE t DETACH PARTITION permanently", "", "ALTER", false},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			words := written("clickhouse", test.sql)[0].Words
			kind, at, ok := lintkit.DetachedForGood(words)
			c.Assert(ok, qt.Equals, test.want)
			c.Assert(kind, qt.Equals, test.kind)
			c.Assert(words[at], qt.Equals, test.name)
		})
	}
}
