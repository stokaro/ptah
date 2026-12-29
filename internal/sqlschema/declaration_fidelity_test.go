package sqlschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

func TestRead_ViewQueryAliases(t *testing.T) {
	for _, body := range []string{"WITH q AS (SELECT a FROM t) SELECT a FROM q", "(SELECT a FROM t)", "((WITH q AS (SELECT a FROM t) SELECT a FROM q))", "/* note */ SELECT a FROM t", `SELECT E'it\'s, ok' FROM t`} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			db := readModel(c, "postgres", "CREATE VIEW v(n) AS "+body+";")
			c.Assert(db.Views, qt.HasLen, 1)
			c.Assert(db.Views[0].Body, qt.Contains, "AS n")
		})
	}
}

func TestRead_MaterializedViewAliases(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "postgres", "CREATE MATERIALIZED VIEW v(n) AS SELECT a FROM t;")
	c.Assert(db.MaterializedViews, qt.HasLen, 1)
	c.Assert(db.MaterializedViews[0].Body, qt.Equals, "SELECT a AS n FROM t")
}

func TestRead_ValuesAliasesRefused(t *testing.T) {
	c := qt.New(t)
	_, _, err := sqlschema.Read([]byte("CREATE VIEW v(n) AS VALUES (1),(2);"), "postgres")
	c.Assert(err, qt.ErrorMatches, "(?s).*VALUES.*")
}

func TestRead_PgArrayTypes(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "postgres", "CREATE TABLE t (a text ARRAY,b integer array[4]); ALTER TABLE t ADD COLUMN c varchar(20) ARRAY;")
	c.Assert(db.Fields, qt.HasLen, 3)
	c.Assert([]string{db.Fields[0].Type, db.Fields[1].Type, db.Fields[2].Type}, qt.DeepEquals, []string{"text[]", "integer[4]", "varchar(20)[]"})
}

func TestRead_SQLiteForeignKeyTableCase(t *testing.T) {
	for _, definition := range []string{"u int REFERENCES Users(id)", "u int, FOREIGN KEY (u) REFERENCES Users(id)"} {
		t.Run(definition, func(t *testing.T) {
			c := qt.New(t)
			db := readModel(c, "sqlite", "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE TABLE orders ("+definition+");")
			statements, err := builtin.GetOrderedCreateStatements(&db, "sqlite")
			c.Assert(err, qt.IsNil)
			c.Assert(strings.ToLower(strings.Join(statements, "\n")), qt.Contains, `references "users"`)
		})
	}
}

func TestRead_SQLiteMissingForeignKeyTable(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "sqlite", "CREATE TABLE orders (u int REFERENCES absent(id));")
	_, err := builtin.GetOrderedCreateStatements(&db, "sqlite")
	c.Assert(err, qt.ErrorMatches, "(?s).*unknown table.*absent.*")
}

func TestRead_LiteralDefaultsRender(t *testing.T) {
	for _, row := range []struct{ dialect, typ, literal string }{
		{"postgres", "bigint", "-1::bigint"}, {"postgres", "numeric", "1e3"}, {"postgres", "bit(3)", "B'101'"},
		{"mysql", "double", "1.5e-3"}, {"mysql", "decimal(3,1)", ".5"}, {"sqlite", "blob", "X'00'"}, {"sqlite", "real", "1e3"},
	} {
		t.Run(row.dialect+"/"+row.typ, func(t *testing.T) {
			c := qt.New(t)
			db := readModel(c, row.dialect, "CREATE TABLE t (a "+row.typ+" DEFAULT "+row.literal+");")
			statements, err := builtin.GetOrderedCreateStatements(&db, row.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, "DEFAULT "+row.literal)
		})
	}
}

func TestRead_SQLiteTriggerDefaultTiming(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "sqlite", "CREATE TABLE t(id integer PRIMARY KEY); CREATE TRIGGER g DELETE ON t BEGIN SELECT 1; END;")
	c.Assert(db.Triggers, qt.HasLen, 1)
	c.Assert(db.Triggers[0].Timing, qt.Equals, "BEFORE")
}

func TestRead_AlterDerivedKey(t *testing.T) {
	c := qt.New(t)
	const create = "CREATE TABLE t(id int PRIMARY KEY,a int);"
	dropped := readModel(c, "postgres", create+"ALTER TABLE t DROP CONSTRAINT IF EXISTS t_pkey;")
	c.Assert(dropped.Fields[0].Primary, qt.IsFalse)
	c.Assert(dropped.Tables[0].PrimaryKey, qt.HasLen, 0)
	renamed := readModel(c, "postgres", create+"ALTER TABLE t RENAME CONSTRAINT t_pkey TO t_pk;")
	c.Assert(renamed.Tables[0].PrimaryKeyName, qt.Equals, "t_pk")
}

func TestRead_DropNamedDefault(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "sqlserver", "CREATE TABLE t(a int CONSTRAINT df_a DEFAULT 0); ALTER TABLE t DROP CONSTRAINT IF EXISTS df_a;")
	c.Assert(db.Fields[0].DefaultConstraintName, qt.Equals, "")
	c.Assert(db.Fields[0].DefaultSet, qt.IsFalse)
	c.Assert(db.Fields[0].DefaultExpr, qt.Equals, "")
}

func TestRead_AlterFoldedKeyNames(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			const create = "CREATE TABLE t(a int, KEY Ix (a));"
			for _, sql := range []string{create + "DROP INDEX ix ON t;", create + "ALTER TABLE t RENAME INDEX ix TO iy; DROP INDEX iy ON t;"} {
				db, _, err := sqlschema.ReadWith(t.Context(), []byte(sql), dialect, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
				c.Assert(err, qt.IsNil)
				c.Assert(db.Indexes, qt.HasLen, 0)
			}
		})
	}
}

func TestRead_AlterFoldedCheck(t *testing.T) {
	c := qt.New(t)
	db := readModel(c, "mysql", "CREATE TABLE t(a int, CONSTRAINT Ck CHECK (a>0)); ALTER TABLE t DROP CHECK ck;")
	c.Assert(db.Constraints, qt.HasLen, 0)
	c.Assert(db.Fields[0].Check, qt.Equals, "")
}
