package planner_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
)

// The tables the tests below declare in parts. Each has the column id, and a key
// over it under the name the test gives.
const (
	namedKeyOnly      = "CREATE TABLE %s (id INTEGER, CONSTRAINT %s PRIMARY KEY (id));\n"
	namedKeyAndUnique = "CREATE TABLE %s (id INTEGER, u INTEGER, CONSTRAINT %s PRIMARY KEY (id), CONSTRAINT %s UNIQUE (u));\n"
	namedKeyAndCheck  = "CREATE TABLE %s (id INTEGER, u INTEGER, CONSTRAINT %s PRIMARY KEY (id), CONSTRAINT %s CHECK (u > 0));\n"
	namedKeyBesideU   = "CREATE TABLE %s (id INTEGER, u INTEGER, CONSTRAINT %s PRIMARY KEY (id));\n"
)

// withNames fills the names of one of the tables above.
func withNames(text string, names ...string) string {
	for _, name := range names {
		text = strings.Replace(text, "%s", name, 1)
	}
	return text
}

var (
	identifierQuotes = strings.NewReplacer(`"`, "", "[", "", "]", "")
	indexRename      = regexp.MustCompile(`EXECUTE IMMEDIATE '(.*?)'`)
)

// bare is each statement on one line without quotes around its names, and only
// the statement an Oracle block runs where it is one.
func bare(statements []string) []string {
	var result []string
	for _, statement := range statements {
		statement = strings.Join(strings.Fields(statement), " ")
		if match := indexRename.FindStringSubmatch(statement); match != nil {
			statement = match[1] + " where the index has the name"
		}
		result = append(result, identifierQuotes.Replace(statement))
	}
	return result
}

// A constraint's name is taken once in a schema on Oracle, and a key's on
// YugabyteDB and PostgreSQL through its index. Each pair of documents renames a
// key beside the constraint that gives the name up, and the plan frees the name
// before the rename takes it, in both directions. Oracle leaves the key's index
// under the old name, which a UNIQUE or another key needs for its own index.
func TestKeyRenameBesideAConstraintOfTheName(t *testing.T) {
	tests := []struct {
		name, dialect, held, declared string
		up, down                      []string
	}{
		{
			name: "a UNIQUE of the table leaves on Oracle", dialect: "oracle",
			held: withNames(namedKeyAndUnique, "a", "k1", "q1"), declared: withNames(namedKeyBesideU, "a", "q1"),
			up: []string{"ALTER TABLE a DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "ALTER INDEX q1 RENAME TO k1 where the index has the name",
				"ALTER TABLE a ADD CONSTRAINT q1 UNIQUE (u)"},
		},
		{
			name: "a CHECK of the table leaves on Oracle", dialect: "oracle",
			held: withNames(namedKeyAndCheck, "a", "k1", "q1"), declared: withNames(namedKeyBesideU, "a", "q1"),
			up:   []string{"ALTER TABLE a DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "ALTER TABLE a ADD CONSTRAINT q1 CHECK (u > 0)"},
		},
		{
			name: "a UNIQUE of the table leaves on YugabyteDB", dialect: "yugabytedb",
			held: withNames(namedKeyAndUnique, "a", "k1", "q1"), declared: withNames(namedKeyBesideU, "a", "q1"),
			up:   []string{"ALTER TABLE a DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "ALTER TABLE a ADD CONSTRAINT q1 UNIQUE (u)"},
		},
		{
			name: "a UNIQUE of the table leaves on CockroachDB", dialect: "cockroachdb",
			held: withNames(namedKeyAndUnique, "a", "k1", "q1"), declared: withNames(namedKeyBesideU, "a", "q1"),
			up:   []string{"ALTER TABLE a DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "ALTER TABLE a ADD CONSTRAINT q1 UNIQUE (u)"},
		},
		{
			name: "a CHECK of the table leaves on SQL Server", dialect: "sqlserver",
			held: withNames(namedKeyAndCheck, "a", "k1", "q1"), declared: withNames(namedKeyBesideU, "a", "q1"),
			up:   []string{"ALTER TABLE a DROP CONSTRAINT q1", "EXEC sp_rename N'k1', N'q1', N'OBJECT'"},
			down: []string{"EXEC sp_rename N'q1', N'k1', N'OBJECT'", "ALTER TABLE a ADD CONSTRAINT q1 CHECK (u > 0)"},
		},
		{
			name: "the key and a UNIQUE of the table trade names on Oracle", dialect: "oracle",
			held: withNames(namedKeyAndUnique, "a", "k1", "q1"), declared: withNames(namedKeyAndUnique, "a", "q1", "k1"),
			up: []string{"ALTER TABLE a DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1",
				"ALTER INDEX k1 RENAME TO q1 where the index has the name", "ALTER TABLE a ADD CONSTRAINT k1 UNIQUE (u)"},
			down: []string{"ALTER TABLE a DROP CONSTRAINT k1", "ALTER TABLE a RENAME CONSTRAINT q1 TO k1",
				"ALTER INDEX q1 RENAME TO k1 where the index has the name", "ALTER TABLE a ADD CONSTRAINT q1 UNIQUE (u)"},
		},
		{
			name: "the key of another table leaves with it on Oracle", dialect: "oracle",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), declared: withNames(namedKeyOnly, "a", "k2"),
			up: []string{"DROP TABLE b PURGE", "ALTER TABLE a RENAME CONSTRAINT k1 TO k2"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT k2 TO k1", "ALTER INDEX k2 RENAME TO k1 where the index has the name",
				"CREATE TABLE b ( id NUMBER(10), CONSTRAINT k2 PRIMARY KEY (id) )"},
		},
		{
			name: "the key of another table leaves with it on YugabyteDB", dialect: "yugabytedb",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), declared: withNames(namedKeyOnly, "a", "k2"),
			up:   []string{"DROP TABLE b", "ALTER TABLE a RENAME CONSTRAINT k1 TO k2"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT k2 TO k1", "CREATE TABLE b ( id INTEGER, CONSTRAINT k2 PRIMARY KEY (id) )"},
		},
		{
			name: "the key of another table leaves with it on CockroachDB, where a table keeps its names", dialect: "cockroachdb",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), declared: withNames(namedKeyOnly, "a", "k2"),
			up:   []string{"ALTER TABLE a RENAME CONSTRAINT k1 TO k2", "DROP TABLE b"},
			down: []string{"CREATE TABLE b ( id INTEGER, CONSTRAINT k2 PRIMARY KEY (id) )", "ALTER TABLE a RENAME CONSTRAINT k2 TO k1"},
		},
		{
			name: "an index of the table takes the name on CockroachDB", dialect: "cockroachdb",
			held: withNames(namedKeyBesideU, "a", "q1"), declared: withNames(namedKeyBesideU, "a", "k1") + "CREATE INDEX q1 ON a (u);\n",
			up:   []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "CREATE INDEX q1 ON a (u)"},
			down: []string{"DROP INDEX a@q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
		},
		{
			name: "an index of the table takes the name on SQL Server", dialect: "sqlserver",
			held: withNames(namedKeyBesideU, "a", "q1"), declared: withNames(namedKeyBesideU, "a", "k1") + "CREATE INDEX q1 ON a (u);\n",
			up:   []string{"EXEC sp_rename N'q1', N'k1', N'OBJECT'", "CREATE INDEX q1 ON a (u)"},
			down: []string{"DROP INDEX q1 ON a", "EXEC sp_rename N'k1', N'q1', N'OBJECT'"},
		},
		{
			name: "a chain of keys on YugabyteDB", dialect: "yugabytedb",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), declared: withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k3"),
			up:   []string{"ALTER TABLE b RENAME CONSTRAINT k2 TO k3", "ALTER TABLE a RENAME CONSTRAINT k1 TO k2"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT k2 TO k1", "ALTER TABLE b RENAME CONSTRAINT k3 TO k2"},
		},
		{
			name: "a chain of keys on PostgreSQL", dialect: "postgres",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), declared: withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k3"),
			up:   []string{"ALTER TABLE b RENAME CONSTRAINT k2 TO k3", "ALTER TABLE a RENAME CONSTRAINT k1 TO k2"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT k2 TO k1", "ALTER TABLE b RENAME CONSTRAINT k3 TO k2"},
		},
		{
			name: "a UNIQUE a foreign key references on Oracle", dialect: "oracle",
			held: withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyAndUnique, "b", "k2", "q1") +
				"CREATE TABLE c (u INTEGER, CONSTRAINT c_fk FOREIGN KEY (u) REFERENCES b (u));\n",
			declared: withNames(namedKeyOnly, "a", "q1") + withNames(namedKeyBesideU, "b", "k2") + "CREATE TABLE c (u INTEGER);\n",
			up:       []string{"ALTER TABLE c DROP CONSTRAINT c_fk", "ALTER TABLE b DROP CONSTRAINT q1", "ALTER TABLE a RENAME CONSTRAINT k1 TO q1"},
			down: []string{"ALTER TABLE a RENAME CONSTRAINT q1 TO k1", "ALTER INDEX q1 RENAME TO k1 where the index has the name",
				"ALTER TABLE b ADD CONSTRAINT q1 UNIQUE (u)", "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (u) REFERENCES b (u)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, err := planBetweenSQL(c, test.dialect, test.held, test.declared)
			c.Assert(err, qt.IsNil)
			c.Assert(bare(up), qt.DeepEquals, test.up)
			down, err := planBetweenSQL(c, test.dialect, test.declared, test.held)
			c.Assert(err, qt.IsNil)
			c.Assert(bare(down), qt.DeepEquals, test.down)
		})
	}
}

// A rename no order makes room for is refused before a statement runs, and the
// refusal names the way on.
func TestKeyRenameWithNoRoomForTheName_FailurePath(t *testing.T) {
	trade := []string{withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k1")}
	moved := []string{withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "c", "k2"), withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k1")}
	kept := []string{withNames(namedKeyOnly, "a", "k1") + withNames(namedKeyOnly, "b", "k2"), withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k2")}
	created := []string{withNames(namedKeyOnly, "a", "k1"), withNames(namedKeyOnly, "a", "k2") + withNames(namedKeyOnly, "b", "k2")}
	tests := []struct {
		name, dialect string
		pair          []string
		want          string
	}{
		{name: "two keys trade names on Oracle", dialect: "oracle", pair: trade, want: `.*part of a name cycle; rename one key to an unused name in a separate migration first`},
		{name: "two keys trade names on YugabyteDB", dialect: "yugabytedb", pair: trade, want: `.*part of a name cycle; rename one key to an unused name in a separate migration first`},
		{name: "two keys trade names on PostgreSQL", dialect: "postgres", pair: trade, want: `.*part of a name cycle; rename one key to an unused name in a separate migration first`},
		{name: "a dropped table gives the name and a created one takes the other on Oracle", dialect: "oracle", pair: moved, want: `.*make the change in two migrations, the first of which drops table "c"`},
		{name: "a dropped table gives the name and a created one takes the other on YugabyteDB", dialect: "yugabytedb", pair: moved, want: `.*make the change in two migrations, the first of which drops table "c"`},
		{name: "a kept key holds the name on Oracle", dialect: "oracle", pair: kept, want: `.*a constraint of table "b" holds that name when the plan is through; .*give one of the two another name`},
		{name: "a created key takes the name too on Oracle", dialect: "oracle", pair: created, want: `.*a constraint of table "b" holds that name when the plan is through; .*give one of the two another name`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planBetweenSQL(c, test.dialect, test.pair[0], test.pair[1])

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}
