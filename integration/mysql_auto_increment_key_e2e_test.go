//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// mysqlKeyRead reads the keys of a database, which the catalog reads of the statement order
// tests leave out for a plain index.
const mysqlKeyRead = `SELECT CONCAT(table_name, ':', index_name, ':', seq_in_index, ':', column_name)
FROM information_schema.statistics WHERE table_schema = DATABASE()`

// autoIncrementKeyCase is a change of a table whose AUTO_INCREMENT column gains or loses its key.
type autoIncrementKeyCase struct {
	name string
	from string
	seed string
	// rows reads what identifies each seeded row, in both schemas.
	rows string
	to   string
}

// autoIncrementKeyBothWays writes the plan of each case, runs it over the seeded rows both ways
// on MySQL and MariaDB, and reads the catalog and the rows back after each.
func autoIncrementKeyBothWays(t *testing.T, cases []autoIncrementKeyCase) {
	t.Helper()
	for _, engine := range catalogOrderEngines[2:] {
		for _, test := range cases {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				dev := engine.target(c)
				pairs := readMigrationPairs(c, diffEngineSteps(c, "", dev, []string{test.from, test.to}))
				target, declared := engine.target(c), engine.target(c)
				reads := append([]string{mysqlKeyRead}, engine.reads...)
				c.Assert(pairs, qt.HasLen, 2)

				applyEngineFile(c, declared, engine.dialect, test.to)
				applyEngineFile(c, target, engine.dialect, pairs[0].Up)
				applyEngineFile(c, target, engine.dialect, test.seed)
				before := catalogReadBack(c, target, reads)
				rows := catalogReadBack(c, target, []string{test.rows})
				applyEngineFile(c, target, engine.dialect, pairs[1].Up)

				c.Assert(catalogReadBack(c, target, reads), qt.DeepEquals, catalogReadBack(c, declared, reads))
				c.Assert(nextPlanOf(c, target, dev, test.to), qt.Contains, "synced")
				c.Assert(catalogReadBack(c, target, []string{test.rows}), qt.DeepEquals, rows)

				applyEngineFile(c, target, engine.dialect, pairs[1].Down)

				c.Assert(catalogReadBack(c, target, reads), qt.DeepEquals, before)
				c.Assert(nextPlanOf(c, target, dev, test.from), qt.Contains, "synced")
				c.Assert(catalogReadBack(c, target, []string{test.rows}), qt.DeepEquals, rows)
			})
		}
	}
}

// TestCompatMigrateDiffE2E_AnAutoIncrementColumnAndItsPlainKey writes each plan, runs it over a
// row both ways and reads the catalog back after each. MySQL and MariaDB answer 1075 to a
// statement that leaves an AUTO_INCREMENT column without a key, so a replay of the schema is
// the first thing that stops where the index comes after the column. The expected values come
// from the same schema applied directly and from what the database held. The next plan has to
// find nothing left to do in either direction.
func TestCompatMigrateDiffE2E_AnAutoIncrementColumnAndItsPlainKey(t *testing.T) {
	autoIncrementKeyBothWays(t, []autoIncrementKeyCase{
		{
			name: "a new table",
			from: "CREATE TABLE z (id int PRIMARY KEY);\n",
			seed: "INSERT INTO z VALUES (1);\n",
			rows: "SELECT CAST(id AS CHAR) FROM z",
			to:   "CREATE TABLE z (id int PRIMARY KEY);\nCREATE TABLE t (id int NOT NULL AUTO_INCREMENT, k int, KEY t_id (id));\n",
		},
		{
			name: "a table gaining the column",
			from: "CREATE TABLE t (k int PRIMARY KEY);\n",
			seed: "INSERT INTO t VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, KEY t_id (id));\n",
		},
		{
			name: "a table losing the column",
			from: "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, KEY t_id (id));\n",
			seed: "INSERT INTO t (k) VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "a table gaining the column and a key over it and another new column",
			from: "CREATE TABLE t (k int PRIMARY KEY);\n",
			seed: "INSERT INTO t VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, v int, KEY t_id_v (id, v));\n",
		},
		{
			name: "a table losing the column and a key over it and another column",
			from: "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, v int, KEY t_id_v (id, v));\n",
			seed: "INSERT INTO t (k) VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, v int);\n",
		},
		{
			name: "a column becoming AUTO_INCREMENT",
			from: "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL);\n",
			seed: "INSERT INTO t VALUES (1, 5);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, KEY t_id (id));\n",
		},
		{
			name: "a column giving AUTO_INCREMENT up",
			from: "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, KEY t_id (id));\n",
			seed: "INSERT INTO t (k) VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL);\n",
		},
		{
			name: "a key that stays while another column changes",
			from: "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, v int, KEY t_id (id));\n",
			seed: "INSERT INTO t (k) VALUES (1);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, id int NOT NULL AUTO_INCREMENT, v bigint, KEY t_id (id));\n",
		},
	})
}

// TestCompatMigrateDiffE2E_AnAutoIncrementColumnAndItsUniqueKey is the same for a key written as
// a UNIQUE constraint of the table. A primary key that lists the column second does not count
// as its key, and MariaDB refuses the drop of a column a key over two columns still lists.
func TestCompatMigrateDiffE2E_AnAutoIncrementColumnAndItsUniqueKey(t *testing.T) {
	autoIncrementKeyBothWays(t, []autoIncrementKeyCase{
		{
			name: "a new table that lists the column second in its primary key",
			from: "CREATE TABLE z (id int PRIMARY KEY);\n",
			seed: "INSERT INTO z VALUES (1);\n",
			rows: "SELECT CAST(id AS CHAR) FROM z",
			to: "CREATE TABLE z (id int PRIMARY KEY);\n" +
				"CREATE TABLE t (id int NOT NULL, seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id, seq), UNIQUE KEY t_seq (seq));\n",
		},
		{
			name: "a table losing the column and two keys that start with it",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY seq (seq), UNIQUE KEY t_seq_k (seq, k));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "a table losing the column out of its primary key",
			from: "CREATE TABLE t (k int, seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (k, seq), UNIQUE KEY t_seq (seq));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "a column giving AUTO_INCREMENT up",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY t_seq_k (seq, k));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL);\n",
		},
		{
			name: "a column giving AUTO_INCREMENT up beside a dropped column of its key",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, w int, UNIQUE KEY t_seq_w (seq, w));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL);\n",
		},
		{
			name: "a column giving up AUTO_INCREMENT and the primary key",
			from: "CREATE TABLE t (k int, seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (k, seq), UNIQUE KEY t_seq (seq));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL);\n",
		},
	})
}

// TestCompatMigrateDiffE2E_AnAutoIncrementColumnBesideItsNeighbors changes the column and its key
// together with what the key touches: another column it lists, another key under its name, the
// primary key, and the column that takes AUTO_INCREMENT over.
func TestCompatMigrateDiffE2E_AnAutoIncrementColumnBesideItsNeighbors(t *testing.T) {
	autoIncrementKeyBothWays(t, []autoIncrementKeyCase{
		{
			name: "a key over a column that changes, beside the primary key",
			from: "CREATE TABLE t (w varchar(20), seq int NOT NULL AUTO_INCREMENT PRIMARY KEY, k int, x int, UNIQUE KEY u (seq, w));\n",
			seed: "INSERT INTO t (w, k) VALUES ('a', 1), ('b', 2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (w text, seq int NOT NULL PRIMARY KEY, k int);\n",
		},
		{
			name: "a table gaining the column with a key over a column that changes",
			from: "CREATE TABLE t (k int PRIMARY KEY, w text);\n",
			seed: "INSERT INTO t VALUES (1, 'a'), (2, 'b');\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, w varchar(20), seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY u (seq, w));\n",
		},
		{
			name: "a table losing the column, its primary key and another column of its key",
			from: "CREATE TABLE t (w int, seq int NOT NULL AUTO_INCREMENT PRIMARY KEY, k int NOT NULL, UNIQUE KEY u (seq, w));\n",
			seed: "INSERT INTO t (w, k) VALUES (1, 1), (2, 2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int NOT NULL PRIMARY KEY);\n",
		},
		{
			name: "a table losing the column and another column of its key",
			from: "CREATE TABLE t (k int PRIMARY KEY, w varchar(20), seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY u (seq, w));\n",
			seed: "INSERT INTO t (k, w) VALUES (1, 'a'), (2, 'b');\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "a table losing the column out of its primary key, and another column of its key",
			from: "CREATE TABLE t (k int, w varchar(20), seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (k, seq), UNIQUE KEY u (seq, w));\n",
			seed: "INSERT INTO t (k, w) VALUES (1, 'a'), (2, 'b');\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "a unique key of a plain column becoming the plain key of a counter",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int, UNIQUE KEY sq (seq));\n",
			seed: "INSERT INTO t VALUES (1, 1), (2, 2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, KEY sq (seq));\n",
		},
		{
			name: "a table losing the column while its key keeps the other one",
			from: "CREATE TABLE t (k int PRIMARY KEY, w int, seq int NOT NULL AUTO_INCREMENT, KEY sq (seq, w));\n",
			seed: "INSERT INTO t (k, w) VALUES (1, 1), (2, 2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, w int, KEY sq (w));\n",
		},
		{
			name: "a column giving AUTO_INCREMENT up while its unique key becomes a plain one",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY sq (seq));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL, KEY sq (seq));\n",
		},
		{
			name: "a table losing the column and a key over two columns under its name",
			from: "CREATE TABLE t (k int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY seq (seq, k), UNIQUE KEY other (seq));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY);\n",
		},
		{
			name: "the primary key and AUTO_INCREMENT moving to a column of the table",
			from: "CREATE TABLE t (k int, b int NOT NULL AUTO_INCREMENT PRIMARY KEY, a int NOT NULL);\n",
			seed: "INSERT INTO t (k, a) VALUES (1, 1), (2, 2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int, b int NOT NULL, a int NOT NULL AUTO_INCREMENT PRIMARY KEY);\n",
		},
		{
			name: "AUTO_INCREMENT moving to an added column while the old one goes",
			from: "CREATE TABLE t (k int PRIMARY KEY, a int NOT NULL AUTO_INCREMENT, UNIQUE KEY u (a));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (k int PRIMARY KEY, b int NOT NULL AUTO_INCREMENT, UNIQUE KEY u (b));\n",
		},
		{
			name: "an added column replacing the AUTO_INCREMENT primary key column",
			from: "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, k int, PRIMARY KEY (id));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (order_id int NOT NULL AUTO_INCREMENT, k int, PRIMARY KEY (order_id));\n",
		},
		{
			name: "the primary key and AUTO_INCREMENT moving to an added column",
			from: "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, k int, PRIMARY KEY (id));\n",
			seed: "INSERT INTO t (k) VALUES (1), (2);\n",
			rows: "SELECT CAST(k AS CHAR) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, order_id int NOT NULL AUTO_INCREMENT, k int, PRIMARY KEY (order_id));\n",
		},
	})
}

// TestCompatMigrateDiffE2E_AnAutoIncrementColumnSharesItsStatement is a change whose index the
// file format moves toward the statement of the column and its key. Both servers answer 1075
// where the index goes between the two.
func TestCompatMigrateDiffE2E_AnAutoIncrementColumnSharesItsStatement(t *testing.T) {
	autoIncrementKeyBothWays(t, []autoIncrementKeyCase{
		{
			name: "the key of an added column takes the name of a plain index",
			from: "CREATE TABLE t (k int NOT NULL, n int NOT NULL, PRIMARY KEY (n), KEY u2 (k));\n",
			seed: "INSERT INTO t VALUES (1, 1), (2, 2);\n",
			rows: "SELECT CONCAT(k, ':', n) FROM t",
			to:   "CREATE TABLE t (k int NOT NULL, n int NOT NULL, id int NOT NULL AUTO_INCREMENT, PRIMARY KEY (n), UNIQUE KEY u2 (id));\n",
		},
		{
			name: "the counter and the primary key move to a column that an index lists second",
			from: "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, seq int NOT NULL, w int NOT NULL, n int NOT NULL, PRIMARY KEY (w), KEY x1 (id));\n",
			seed: "INSERT INTO t VALUES (1, 5, 1, 1), (2, 6, 2, 2);\n",
			rows: "SELECT CONCAT_WS(':', id, seq, w, n) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, seq int NOT NULL AUTO_INCREMENT, w int NOT NULL, n int NOT NULL, PRIMARY KEY (seq), KEY x1 (n, seq));\n",
		},
		{
			name: "a counter becomes BLOB and another column takes over under the primary key",
			from: "CREATE TABLE t (id int NOT NULL, a int NOT NULL AUTO_INCREMENT, b int NOT NULL, PRIMARY KEY (id), KEY ka (a));\n",
			seed: "INSERT INTO t VALUES (3, 1, 7), (4, 2, 8);\n",
			rows: "SELECT CONCAT_WS(':', id, a, b) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, a blob, b int NOT NULL AUTO_INCREMENT, PRIMARY KEY (b, id));\n",
		},
		{
			name: "a counter becomes TEXT and gives up its UNIQUE key",
			from: "CREATE TABLE t (id int NOT NULL, a int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id), UNIQUE KEY ka (a));\n",
			seed: "INSERT INTO t VALUES (3, 1), (4, 2);\n",
			rows: "SELECT CONCAT_WS(':', id, a) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, a text, PRIMARY KEY (id));\n",
		},
		{
			name: "a counter comes back under a key over a column that becomes TEXT",
			from: "CREATE TABLE t (id int, seq int NOT NULL AUTO_INCREMENT, w text NOT NULL, PRIMARY KEY (seq));\n",
			seed: "INSERT INTO t VALUES (3, 1, '7'), (4, 2, '8');\n",
			rows: "SELECT CONCAT_WS(':', id, seq, w) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, seq int, w int NOT NULL, KEY x1 (id, seq, w));\n",
		},
		{
			name: "a column becomes a counter under a primary key over two columns",
			from: "CREATE TABLE t (id int NOT NULL, seq int NOT NULL, PRIMARY KEY (id));\n",
			seed: "INSERT INTO t VALUES (1, 5), (2, 6);\n",
			rows: "SELECT CONCAT(id, ':', seq) FROM t",
			to:   "CREATE TABLE t (id int NOT NULL, seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (seq, id));\n",
		},
	})
}

// TestSchemaApplyE2E_AColumnAndTheKeyOverIt_HappyPath applies the changes of a column that the
// server takes only in the statement of a key, or only behind it, and back. A column that becomes
// AUTO_INCREMENT under the primary key the plan replaces answers 1075 ahead of it. MySQL answers
// 1170 to one that becomes TEXT under a key and 3152 to JSON, and MariaDB 1170 under a primary key.
// A counter that becomes TEXT changes first, since another column starts counting only behind it.
func TestSchemaApplyE2E_AColumnAndTheKeyOverIt_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		from string
		to   string
	}{
		{
			name: "a primary key over the counter, beside an index that lists it second",
			from: "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, seq int NOT NULL, w int NOT NULL, n int NOT NULL, PRIMARY KEY (w), KEY x1 (id));",
			to:   "CREATE TABLE t (id int NOT NULL, seq int NOT NULL AUTO_INCREMENT, w int NOT NULL, n int NOT NULL, PRIMARY KEY (seq), KEY x1 (n, seq));",
		},
		{
			name: "a primary key over two columns, and the counter gets wider",
			from: "CREATE TABLE t (id int NOT NULL, seq int, PRIMARY KEY (id));",
			to:   "CREATE TABLE t (id int NOT NULL, seq bigint NOT NULL AUTO_INCREMENT, PRIMARY KEY (seq, id));",
		},
		{
			name: "a column of the old primary key goes",
			from: "CREATE TABLE t (id int NOT NULL, seq int NOT NULL, old int NOT NULL, PRIMARY KEY (old, id));",
			to:   "CREATE TABLE t (id int NOT NULL, seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (seq, id));",
		},
		{
			name: "a column becomes TEXT and its index goes",
			from: "CREATE TABLE t (id int NOT NULL, w varchar(20), PRIMARY KEY (id), KEY x1 (w));",
			to:   "CREATE TABLE t (id int NOT NULL, w text, PRIMARY KEY (id));",
		},
		{
			name: "a column becomes JSON and its UNIQUE key goes",
			from: "CREATE TABLE t (id int NOT NULL, w varchar(20), PRIMARY KEY (id), UNIQUE KEY u1 (w));",
			to:   "CREATE TABLE t (id int NOT NULL, w json, PRIMARY KEY (id));",
		},
		{
			name: "a counter becomes TEXT and another column takes over",
			from: "CREATE TABLE t (id int NOT NULL, a int NOT NULL AUTO_INCREMENT, b int NOT NULL, PRIMARY KEY (id), KEY ka (a), KEY kb (b));",
			to:   "CREATE TABLE t (id int NOT NULL, a text, b int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id), KEY kb (b));",
		},
		{
			name: "a counter becomes TEXT and a new column takes over",
			from: "CREATE TABLE t (id int NOT NULL, a int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id), KEY ka (a));",
			to:   "CREATE TABLE t (id int NOT NULL, a text, c int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id), KEY kc (c));",
		},
		{
			name: "a column becomes TEXT and another column takes its primary key",
			from: "CREATE TABLE t (id int NOT NULL, w varchar(20) NOT NULL, PRIMARY KEY (w), KEY x1 (id, w));",
			to:   "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT, w text NOT NULL, PRIMARY KEY (id));",
		},
	}
	for _, engine := range catalogOrderEngines[2:] {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				target, declared := engine.target(c), engine.target(c)
				reads := append([]string{mysqlKeyRead}, engine.reads...)
				schemas := c.TempDir()
				apply := func(database, schema string) (string, string, error) {
					path := filepath.Join(schemas, "schema.sql")
					c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
					return runPtahSplitStreams(c.Context(), []string{
						"schema", "apply", "--db-url", database, "--schema-file", path, "--auto-approve", "--allow-value-rounding",
					})
				}
				_, diagnostics, err := apply(declared, test.to)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
				_, diagnostics, err = apply(target, test.from)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
				before := catalogReadBack(c, target, reads)

				_, diagnostics, err = apply(target, test.to)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
				c.Assert(catalogReadBack(c, target, reads), qt.DeepEquals, catalogReadBack(c, declared, reads))
				again, diagnostics, err := apply(target, test.to)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
				c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")

				_, diagnostics, err = apply(target, test.from)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
				c.Assert(catalogReadBack(c, target, reads), qt.DeepEquals, before)
			})
		}
	}
}
