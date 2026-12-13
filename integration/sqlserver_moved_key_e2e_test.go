//go:build integration

package integration_test

import (
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// The schema k1r holds and declares: u's primary key is t_n_check, on id, and
// c1 and c2 reference it; the file moves the key to k without a name, drops
// c1's foreign key and points c2's at k, and widens t.n under a CHECK the
// server named.
var (
	k1rReferences = []string{
		"CREATE TABLE c1 (id int PRIMARY KEY, u_id int CONSTRAINT fk1 REFERENCES u (id))",
		"CREATE TABLE c2 (id int PRIMARY KEY, u_id int CONSTRAINT fk2 REFERENCES u (id))",
		"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
		"INSERT INTO t VALUES (1, 5)",
	}
	k1rMoved = "CREATE TABLE u (id int NOT NULL, k int NOT NULL PRIMARY KEY);\n" +
		"CREATE TABLE c1 (id int PRIMARY KEY, u_id int);\n" +
		"CREATE TABLE c2 (id int PRIMARY KEY, u_id int CONSTRAINT fk2 REFERENCES u (k));\n"
)

// TestMigrationsMoveOrRenameASQLServerKey_HappyPath generates, applies and
// rolls back a migration that moves or renames a primary key, reads the keys,
// the foreign keys and the CHECKs back after the up and after the down, and
// finds the database synced with the file after the up and with the held
// statements after the down.
//
//   - A primary key a foreign key references moves to another column, and the
//     foreign key follows it. SQL Server refuses to drop the key while the
//     foreign key stands with error 3725, so the foreign key leaves first and
//     comes back after the new key (stokaro/ptah#7393).
//   - A primary key moves while the file keeps a foreign key over the old
//     columns and gives them a UNIQUE (p2). The foreign key leaves ahead of
//     the key and comes back unchanged after the keys; the down drops the
//     UNIQUE before it adds the foreign key back, which binds to the UNIQUE
//     where both keys stand, and the drop of the UNIQUE then fails with
//     error 3725.
//   - A primary key renamed in place beside a foreign key the file adds over
//     it (zren) is renamed with sp_rename, not dropped ahead with the keys an
//     added foreign key references: dropped there, it is gone before the
//     rename, and the ADD of the foreign key fails with error 1750.
//   - A primary key moves under another name. SQL Server holds one key per
//     table and refuses the new one with error 1779 while the old one stands,
//     so the old key goes first.
//   - A key the file renames holds the name a CHECK the server named comes
//     back under on another table. The key is renamed ahead of the column
//     change. Dropped there instead, the key is gone, and the rename where keys
//     are renamed renames the CHECK: the up succeeds and leaves u without a key.
//   - A key renamed in place beside a column change under a CHECK the server
//     named, on the same table and on another one (q4c2, q4c). The rollback
//     starts from the table the up leaves, keys renamed, so it drops the CHECK
//     the up named before it changes the column back. Without that table the
//     down changes the column under the CHECK and fails with Msg 5074.
//   - The two remedies the refusal of k1r gives: the CHECK named in the same
//     change, and the key renamed in a change of its own, then k1r itself; and
//     the key moved and renamed in the same change.
func TestMigrationsMoveOrRenameASQLServerKey_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		up       []string
		down     []string
	}{
		{
			name: "a primary key a foreign key references moves",
			held: []string{
				"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_pk PRIMARY KEY (id))",
				"INSERT INTO u VALUES (1, 1)",
				"CREATE TABLE c2 (id int PRIMARY KEY, uid int, CONSTRAINT fk2 FOREIGN KEY (uid) REFERENCES u (id))",
				"INSERT INTO c2 VALUES (1, 1)",
			},
			document: "CREATE TABLE u (id int NOT NULL, k int NOT NULL PRIMARY KEY);\n" +
				"CREATE TABLE c2 (id int PRIMARY KEY, uid int, CONSTRAINT fk2 FOREIGN KEY (uid) REFERENCES u (k));\n",
			up:   []string{"c2.* PK (id)", "c2.fk2 F -> u (k)", "u.u_pk PK (k)"},
			down: []string{"c2.* PK (id)", "c2.fk2 F -> u (id)", "u.u_pk PK (id)"},
		},
		{
			name: "p2: a primary key moves beside a foreign key the file keeps over a UNIQUE on the old columns",
			held: []string{
				"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_a PRIMARY KEY (id))",
				"INSERT INTO u VALUES (1, 1)",
				"CREATE TABLE c (id int PRIMARY KEY, uid int CONSTRAINT fk_c REFERENCES u (id))",
				"INSERT INTO c VALUES (1, 1)",
			},
			document: "CREATE TABLE u (id int NOT NULL CONSTRAINT u_id_uq UNIQUE, k int NOT NULL, CONSTRAINT u_b PRIMARY KEY (k));\n" +
				"CREATE TABLE c (id int PRIMARY KEY, uid int CONSTRAINT fk_c REFERENCES u (id));\n",
			up:   []string{"c.* PK (id)", "c.fk_c F -> u (id)", "u.u_b PK (k)", "u.u_id_uq UQ (id)"},
			down: []string{"c.* PK (id)", "c.fk_c F -> u (id)", "u.u_a PK (id)"},
		},
		{
			name: "zren: a primary key renamed in place beside a foreign key the file adds over it",
			held: []string{
				"CREATE TABLE u (id int CONSTRAINT u_a PRIMARY KEY)",
				"INSERT INTO u VALUES (1)",
				"CREATE TABLE c (id int PRIMARY KEY, uid int)",
				"INSERT INTO c VALUES (1, 1)",
			},
			document: "CREATE TABLE u (id int CONSTRAINT u_b PRIMARY KEY);\n" +
				"CREATE TABLE c (id int PRIMARY KEY, uid int CONSTRAINT fk_c REFERENCES u (id));\n",
			up:   []string{"c.* PK (id)", "c.fk_c F -> u (id)", "u.u_b PK (id)"},
			down: []string{"c.* PK (id)", "u.u_a PK (id)"},
		},
		{
			name:     "a primary key moves under another name",
			held:     []string{"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_a PRIMARY KEY (id))"},
			document: "CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_b PRIMARY KEY (k));\n",
			up:       []string{"u.u_b PK (k)"},
			down:     []string{"u.u_a PK (id)"},
		},
		{
			name: "a primary key the file renames holds the name of the CHECK",
			held: []string{
				"CREATE TABLE u (id int CONSTRAINT t_n_check PRIMARY KEY)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int CONSTRAINT u_pk PRIMARY KEY);\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up:   []string{"t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.u_pk PK (id)"},
			down: []string{"t.* C ([n]>(0))", "t.* PK (id)", "u.t_n_check PK (id)"},
		},
		{
			name: "q4c2: a primary key renamed beside a column change under a CHECK",
			held: []string{
				"CREATE TABLE u (id int CONSTRAINT u_a PRIMARY KEY, m int CHECK (m > 0))",
				"INSERT INTO u VALUES (1, 1)",
			},
			document: "CREATE TABLE u (id int CONSTRAINT u_b PRIMARY KEY, m bigint CHECK (m > 0));\n",
			up:       []string{"u.u_b PK (id)", "u.u_m_check C ([m]>(0))"},
			down:     []string{"u.* C ([m]>(0))", "u.u_a PK (id)"},
		},
		{
			name: "q4c: a primary key renamed off the CHECK name beside column changes on both tables",
			held: []string{
				"CREATE TABLE u (id int CONSTRAINT t_n_check PRIMARY KEY, m int CHECK (m > 0))",
				"INSERT INTO u VALUES (1, 1)",
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0))",
				"INSERT INTO t VALUES (1, 5)",
			},
			document: "CREATE TABLE u (id int CONSTRAINT u_pk PRIMARY KEY, m bigint CHECK (m > 0));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up:   []string{"t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.u_m_check C ([m]>(0))", "u.u_pk PK (id)"},
			down: []string{"t.* C ([n]>(0))", "t.* PK (id)", "u.* C ([m]>(0))", "u.t_n_check PK (id)"},
		},
		{
			name:     "k1r with the CHECK named in the same change",
			held:     append([]string{"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT t_n_check PRIMARY KEY (id))"}, k1rReferences...),
			document: k1rMoved + "CREATE TABLE t (id int PRIMARY KEY, n bigint CONSTRAINT ck_n CHECK (n > 0));\n",
			up: []string{
				"c1.* PK (id)", "c2.* PK (id)", "c2.fk2 F -> u (k)", "t.* PK (id)", "t.ck_n C ([n]>(0))", "u.t_n_check PK (k)",
			},
			down: []string{
				"c1.* PK (id)", "c1.fk1 F -> u (id)", "c2.* PK (id)", "c2.fk2 F -> u (id)", "t.* C ([n]>(0))", "t.* PK (id)",
				"u.t_n_check PK (id)",
			},
		},
		{
			name: "k1r's key renamed in a change of its own",
			held: append([]string{"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT t_n_check PRIMARY KEY (id))"}, k1rReferences...),
			document: "CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_pk2 PRIMARY KEY (id));\n" +
				"CREATE TABLE c1 (id int PRIMARY KEY, u_id int CONSTRAINT fk1 REFERENCES u (id));\n" +
				"CREATE TABLE c2 (id int PRIMARY KEY, u_id int CONSTRAINT fk2 REFERENCES u (id));\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int CHECK (n > 0));\n",
			up: []string{
				"c1.* PK (id)", "c1.fk1 F -> u (id)", "c2.* PK (id)", "c2.fk2 F -> u (id)", "t.* C ([n]>(0))", "t.* PK (id)",
				"u.u_pk2 PK (id)",
			},
			down: []string{
				"c1.* PK (id)", "c1.fk1 F -> u (id)", "c2.* PK (id)", "c2.fk2 F -> u (id)", "t.* C ([n]>(0))", "t.* PK (id)",
				"u.t_n_check PK (id)",
			},
		},
		{
			name:     "k1r with the key moved under another name in the same change",
			held:     append([]string{"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT t_n_check PRIMARY KEY (id))"}, k1rReferences...),
			document: strings.Replace(k1rMoved, "k int NOT NULL PRIMARY KEY", "k int NOT NULL CONSTRAINT u_pk2 PRIMARY KEY", 1) + "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up: []string{
				"c1.* PK (id)", "c2.* PK (id)", "c2.fk2 F -> u (k)", "t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.u_pk2 PK (k)",
			},
			down: []string{
				"c1.* PK (id)", "c1.fk1 F -> u (id)", "c2.* PK (id)", "c2.fk2 F -> u (id)", "t.* C ([n]>(0))", "t.* PK (id)",
				"u.t_n_check PK (id)",
			},
		},
		{
			name:     "k1r after its key was renamed",
			held:     append([]string{"CREATE TABLE u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_pk2 PRIMARY KEY (id))"}, k1rReferences...),
			document: k1rMoved + "CREATE TABLE t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
			up: []string{
				"c1.* PK (id)", "c2.* PK (id)", "c2.fk2 F -> u (k)", "t.* PK (id)", "t.t_n_check C ([n]>(0))", "u.u_pk2 PK (k)",
			},
			down: []string{
				"c1.* PK (id)", "c1.fk1 F -> u (id)", "c2.* PK (id)", "c2.fk2 F -> u (id)", "t.* C ([n]>(0))", "t.* PK (id)",
				"u.u_pk2 PK (id)",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerRoundTrip(c, test.held, test.document, sqlServerConstraintRows, sqlServerConstraintRows)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsGiveOrTakeASQLServerKeyOverANullableColumn_HappyPath generates,
// applies and rolls back a migration that gives a nullable column a primary
// key, and one that drops a primary key and lets its column take NULL. SQL
// Server refuses a key over a nullable column with error 8111 and keeps the
// column NOT NULL when the key goes, so each plan states the column change
// and orders it around the key. The rollback of the first starts from the
// table the up leaves, key and all; the key leaves first there, and the
// refusal of a column change under a key leaves such a key out.
func TestMigrationsGiveOrTakeASQLServerKeyOverANullableColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []string
		document string
		up       []string
		down     []string
	}{
		{
			name:     "a nullable column gains a key",
			held:     []string{"CREATE TABLE t (id int NULL, n int)", "INSERT INTO t VALUES (1, 1)"},
			document: "CREATE TABLE t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, n int);\n",
			up:       []string{"t.t_pk PK (id)"},
		},
		{
			name:     "a key leaves and its column takes NULL",
			held:     []string{"CREATE TABLE t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, n int)", "INSERT INTO t VALUES (1, 1)"},
			document: "CREATE TABLE t (id int NULL, n int);\n",
			down:     []string{"t.t_pk PK (id)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := sqlServerRoundTrip(c, test.held, test.document, sqlServerConstraintRows, sqlServerConstraintRows)

			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestMigrationsMoveASQLServerKeyUnderAForeignKeyOfAnotherSchema_HappyPath
// generates, applies and rolls back a migration that moves the primary key of
// dbo.u off id while the file keeps s2.c.fk_s2 over u (id) and gives id a
// UNIQUE (p4). SQL Server keeps the foreign key bound to the key it was added
// over and refuses to drop that key with error 3725, in either schema, so the
// foreign key leaves first and comes back unchanged after the keys, in both
// directions. The read covers both schemas: a foreign key in a schema the
// read leaves out is not seen, and nothing plans it.
func TestMigrationsMoveASQLServerKeyUnderAForeignKeyOfAnotherSchema_HappyPath(t *testing.T) {
	t.Setenv("PTAH_SCHEMAS", "dbo,s2")
	c := qt.New(t)
	held := []string{
		"CREATE SCHEMA s2",
		"CREATE TABLE dbo.u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_a PRIMARY KEY (id))",
		"INSERT INTO dbo.u VALUES (1, 1)",
		"CREATE TABLE s2.c (id int PRIMARY KEY, uid int CONSTRAINT fk_s2 REFERENCES dbo.u (id))",
		"INSERT INTO s2.c VALUES (1, 1)",
	}
	document := "CREATE TABLE dbo.u (id int NOT NULL CONSTRAINT u_id_uq UNIQUE, k int NOT NULL, CONSTRAINT u_b PRIMARY KEY (k));\n" +
		"CREATE TABLE s2.c (id int PRIMARY KEY, uid int CONSTRAINT fk_s2 REFERENCES dbo.u (id));\n"

	up, down := sqlServerRoundTrip(c, held, document, sqlServerConstraintRows, sqlServerConstraintRows)

	c.Assert(up, qt.DeepEquals, []string{"c.* PK (id)", "c.fk_s2 F -> u (id)", "u.u_b PK (k)", "u.u_id_uq UQ (id)"})
	c.Assert(down, qt.DeepEquals, []string{"c.* PK (id)", "c.fk_s2 F -> u (id)", "u.u_a PK (id)"})
}

// TestMigrationsRefuseASQLServerKeyDropUnderAForeignKeyOfAnUnreadSchema_FailurePath
// reads only dbo while s2.c.fk_s2 references dbo.u (id), and generates a
// migration from a file that moves the primary key of dbo.u off id (p5), or
// drops dbo.u (p6). The plan never sees the foreign key, so it cannot drop it
// first and add it back, and the server refuses the drop after the migration
// has started: error 3725 for the key, error 3726 for the table. The plan is
// refused before anything runs instead, naming the foreign key and its
// schema, and the database keeps its keys. Reading both schemas runs the
// move ([TestMigrationsMoveASQLServerKeyUnderAForeignKeyOfAnotherSchema_HappyPath];
// stokaro/ptah#7409).
func TestMigrationsRefuseASQLServerKeyDropUnderAForeignKeyOfAnUnreadSchema_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     string
	}{
		{
			name:     "p5: the primary key moves",
			document: "CREATE TABLE u (id int NOT NULL CONSTRAINT u_id_uq UNIQUE, k int NOT NULL, CONSTRAINT u_b PRIMARY KEY (k));\n",
			want:     `the plan drops primary key constraint "u_a" of table "dbo.u", which foreign key "s2.fk_s2" references from schema "s2"`,
		},
		{
			name:     "p6: the table goes",
			document: "CREATE TABLE v (id int PRIMARY KEY);\n",
			want:     `the plan drops table "dbo.u", which foreign key "s2.fk_s2" references from schema "s2"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c,
				"CREATE SCHEMA s2",
				"CREATE TABLE dbo.u (id int NOT NULL, k int NOT NULL, CONSTRAINT u_a PRIMARY KEY (id))",
				"INSERT INTO dbo.u VALUES (1, 1)",
				"CREATE TABLE s2.c (id int PRIMARY KEY, uid int CONSTRAINT fk_s2 REFERENCES dbo.u (id))",
				"INSERT INTO s2.c VALUES (1, 1)")

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
				"--migrations-dir", filepath.Join(c.TempDir(), "m"), "--schema-file", sqlServerSchemaFile(c, test.document))

			c.Assert(generated.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(generated.Stderr, qt.Contains, test.want)
			c.Assert(generated.Stderr, qt.Contains, `add schema "s2" to the schemas the run reads`)
			c.Assert(sqlServerConstraintRows(c, database), qt.DeepEquals, []string{"c.* PK (id)", "c.fk_s2 F -> u (id)", "u.u_a PK (id)"})
		})
	}
}
