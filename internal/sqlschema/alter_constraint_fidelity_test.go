package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

func TestRead_DroppedPrimaryKeyNullability_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, dialect, alter string
		nullable             bool
	}{
		{"postgres keeps NOT NULL", platform.Postgres, "ALTER TABLE t DROP CONSTRAINT pk;", false},
		{"postgres explicit drop", platform.Postgres, "ALTER TABLE t DROP CONSTRAINT pk; ALTER TABLE t ALTER COLUMN b DROP NOT NULL;", true},
		{"mysql keeps NOT NULL", platform.MySQL, "ALTER TABLE t DROP PRIMARY KEY;", false},
		{"oracle drops implied NOT NULL", platform.Oracle, "ALTER TABLE t DROP CONSTRAINT pk;", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const table = "CREATE TABLE t (a int, b int, c int, CONSTRAINT pk PRIMARY KEY (a, b));\n"

			db, _, err := sqlschema.Read([]byte(table+test.alter), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Check(db.Tables[0].PrimaryKey, qt.HasLen, 0)
			c.Check(fieldOf(c, db, "b").Nullable, qt.Equals, test.nullable)
			c.Check(fieldOf(c, db, "c").Nullable, qt.IsTrue)
		})
	}
}

func TestRead_ModifyColumnRetainsMySQLCheck_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, alter, wantAddedName, wantAddedCheck string
	}{
		{"omit a second check", "ALTER TABLE t MODIFY a bigint;", "", ""},
		{"add an unnamed check", "ALTER TABLE t MODIFY a bigint CHECK (a > 1);", "t_chk_2", "a > 1"},
		{"add a named check", "ALTER TABLE t MODIFY a bigint CONSTRAINT newer CHECK (a > 1);", "newer", "a > 1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, _, err := sqlschema.Read([]byte("CREATE TABLE t (a int CHECK (a > 0));\n"+test.alter), platform.MySQL)

			c.Assert(err, qt.IsNil)
			c.Assert(db.Constraints, qt.HasLen, 1)
			c.Check(db.Constraints[0].Name, qt.Equals, "t_chk_1")
			c.Check(db.Constraints[0].CheckExpression, qt.Equals, "a > 0")
			a := fieldOf(c, db, "a")
			c.Check(a.CheckName, qt.Equals, test.wantAddedName)
			c.Check(a.Check, qt.Equals, test.wantAddedCheck)
		})
	}
}

func TestRead_DropKeepsOtherObjectsWithTheSameName_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		wantIndexes        int
		wantConstraints    []string
	}{
		{"index and foreign key", platform.MySQL,
			"CREATE TABLE p (id int PRIMARY KEY); CREATE TABLE t (a int, b int, KEY k (a), KEY cover (a,b), CONSTRAINT k FOREIGN KEY (a) REFERENCES p(id)); ALTER TABLE t DROP INDEX k;",
			1, []string{"FOREIGN KEY"}},
		{"index and check", platform.MySQL,
			"CREATE TABLE t (a int, KEY k (a), CONSTRAINT k CHECK (a > 0)); DROP INDEX k ON t;", 0, []string{"CHECK"}},
		{"check beside index", platform.MySQL,
			"CREATE TABLE t (a int, KEY k (a), CONSTRAINT k CHECK (a > 0)); ALTER TABLE t DROP CHECK k;", 1, nil},
		{"foreign key beside index", platform.Postgres,
			"CREATE TABLE p (id int PRIMARY KEY); CREATE TABLE t (a int, CONSTRAINT k FOREIGN KEY (a) REFERENCES p(id)); CREATE INDEX k ON t(a); ALTER TABLE t DROP CONSTRAINT k;",
			1, nil},
		{"renamed column with an own unique key", platform.MySQL,
			"CREATE TABLE t (b int UNIQUE); ALTER TABLE t RENAME COLUMN b TO c; ALTER TABLE t DROP INDEX B;",
			0, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			var kinds []string
			for _, key := range db.Constraints {
				kinds = append(kinds, key.Type)
			}
			c.Check(kinds, qt.DeepEquals, test.wantConstraints)
			c.Check(db.Indexes, qt.HasLen, test.wantIndexes)
		})
	}
}

func TestRead_DropIndexNamesACheck_FailurePath(t *testing.T) {
	c := qt.New(t)

	db, _, err := sqlschema.Read([]byte("CREATE TABLE t (a int, CONSTRAINT k CHECK (a > 0)); DROP INDEX k ON t;"), platform.MySQL)

	c.Assert(err, qt.ErrorMatches, `.*DROP CONSTRAINT k names a constraint this schema does not declare by that name`)
	c.Check(db, qt.DeepEquals, schemamodel.Database{})
}
