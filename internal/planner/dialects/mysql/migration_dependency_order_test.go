package mysql_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func planColumnDependencies(c *qt.C, dialect, beforeSQL, afterSQL string) (string, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	options := sqlschema.Options{Owners: runtime.SQL()}
	before, _, err := sqlschema.ReadWith(c.Context(), []byte(beforeSQL), dialect, nil, options)
	c.Assert(err, qt.IsNil)
	after, _, err := sqlschema.ReadWith(c.Context(), []byte(afterSQL), dialect, nil, options)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareSchemas(c.Context(), &after, &before, dialect, runtime)
	c.Assert(err, qt.IsNil)
	return planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, dialect)
}

func TestMySQLColumnDependencies(t *testing.T) {
	const parentInt = `CREATE TABLE users (id int PRIMARY KEY); `
	const parentBigint = `CREATE TABLE users (id bigint PRIMARY KEY); `
	const childID = `CREATE TABLE orders (id int PRIMARY KEY); `
	const child = `CREATE TABLE orders (id int PRIMARY KEY, user_id bigint, CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id)); `
	const simple = `CREATE TABLE t (id int PRIMARY KEY);`
	for _, test := range []struct {
		name, before, after string
		ordered, absent     []string
	}{
		{"new foreign key on a new table", parentInt, parentBigint + child, []string{"MODIFY COLUMN `id` bigint", "ADD CONSTRAINT", "REFERENCES `users`"}, []string{"DROP FOREIGN KEY"}},
		{"new foreign key on a new column", parentInt + childID, parentBigint + child, []string{"ADD COLUMN `user_id`", "MODIFY COLUMN `id` bigint", "ADD CONSTRAINT"}, []string{"DROP FOREIGN KEY"}},
		{"new foreign key after a unique index", parentInt + childID,
			`CREATE TABLE users (id int PRIMARY KEY, code int NOT NULL); CREATE UNIQUE INDEX uq ON users(code); CREATE TABLE orders (id int PRIMARY KEY, code int, CONSTRAINT fk_code FOREIGN KEY (code) REFERENCES users(code));`,
			[]string{"ADD COLUMN `code`", "CREATE UNIQUE INDEX `uq`", "FOREIGN KEY"}, []string{"DROP FOREIGN KEY"}},
		{"index gives way to a foreign key", parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, KEY ix(uid));`,
			parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, CONSTRAINT fkx FOREIGN KEY (uid) REFERENCES users(id));`,
			[]string{"DROP INDEX `ix`, ADD CONSTRAINT `fkx` FOREIGN KEY"}, nil},
		{"composite index gives way to a foreign key", parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, KEY ix(uid, id));`,
			parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, CONSTRAINT fkx FOREIGN KEY (uid) REFERENCES users(id));`,
			[]string{"DROP INDEX `ix`, ADD CONSTRAINT `fkx` FOREIGN KEY"}, nil},
		{"unique key gives way to a foreign key", parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, UNIQUE KEY ix(uid));`,
			parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, CONSTRAINT fkx FOREIGN KEY (uid) REFERENCES users(id));`,
			[]string{"DROP INDEX `ix`, ADD CONSTRAINT `fkx` FOREIGN KEY"}, nil},
		{"index gives way to a replacement foreign key", parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, KEY ix(uid), CONSTRAINT old_fk FOREIGN KEY (uid) REFERENCES users(id));`,
			parentInt + `CREATE TABLE orders (id int PRIMARY KEY, uid int, CONSTRAINT fkx FOREIGN KEY (uid) REFERENCES users(id));`,
			[]string{"DROP INDEX `ix`, ADD CONSTRAINT `fkx` FOREIGN KEY", "DROP FOREIGN KEY `old_fk`"}, nil},
		{"generate after source", simple, `CREATE TABLE t (id int PRIMARY KEY, g int GENERATED ALWAYS AS (source + 1) STORED, source int);`, []string{"ADD COLUMN `source`", "ADD COLUMN `g`"}, nil},
		{"drop generated column before source", `CREATE TABLE t (id int PRIMARY KEY, source int, g int GENERATED ALWAYS AS (source + 1) STORED);`, simple, []string{"DROP COLUMN `g`", "DROP COLUMN `source`"}, nil},
		{"default after source", simple, `CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT (source + 1), source int DEFAULT 1);`, []string{"ADD COLUMN `source`", "ADD COLUMN `a`"}, nil},
		{"drop spatial index before relaxing nullability", `CREATE TABLE t (id int PRIMARY KEY, p POINT NOT NULL, SPATIAL KEY ix(p));`,
			`CREATE TABLE t (id int PRIMARY KEY, p POINT);`, []string{"DROP INDEX `ix`", "MODIFY COLUMN `p`"}, nil},
		{"drop fulltext index before changing type", `CREATE TABLE t (id int PRIMARY KEY, p TEXT, FULLTEXT KEY ix(p));`,
			`CREATE TABLE t (id int PRIMARY KEY, p int);`, []string{"DROP INDEX `ix`", "MODIFY COLUMN `p`"}, nil},
		{"drop index before widening varchar", `CREATE TABLE t (id int PRIMARY KEY, p VARCHAR(20), KEY ix(p));`,
			`CREATE TABLE t (id int PRIMARY KEY, p VARCHAR(1000));`, []string{"DROP INDEX `ix`", "MODIFY COLUMN `p`"}, nil},
		{"rebuild index with prefix after a column becomes text", `CREATE TABLE t (id int PRIMARY KEY, p VARCHAR(20), KEY ix(p));`,
			`CREATE TABLE t (id int PRIMARY KEY, p TEXT, KEY ix(p(10)));`, []string{"DROP INDEX `ix`", "MODIFY COLUMN `p`", "CREATE INDEX `ix`"}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := planColumnDependencies(c, "mysql", test.before, test.after)
			c.Assert(err, qt.IsNil)
			remaining := sql
			for _, fragment := range test.ordered {
				position := strings.Index(remaining, fragment)
				c.Assert(position >= 0, qt.IsTrue, qt.Commentf("missing %q out of the expected order in:\n%s", fragment, sql))
				remaining = remaining[position+len(fragment):]
			}
			for _, fragment := range test.absent {
				c.Assert(sql, qt.Not(qt.Contains), fragment)
			}
		})
	}
}

func TestMySQLChangesOnlyThePhysicalHostsOfEmbeddedForeignKeys(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const definition = `package schema
type Base struct {
  //ptah:schema:field name="user_id" type="INT" not_null="true" foreign="users(id)" foreign_key_name="fk_user"
  UserID int
}
//ptah:schema:table name="users" schema="b"
type User struct {
  //ptah:schema:field name="id" type="INT" primary="true"
  ID int
}
//ptah:schema:table name="orders" schema="app"
type Order struct {
  //ptah:schema:field name="id" type="INT" primary="true"
  ID int
  //ptah:embedded mode="inline"
  Base
}
`
	before, _, err := sqlschema.ReadWith(c.Context(), []byte(`CREATE TABLE b.users (id int PRIMARY KEY);
CREATE TABLE app.orders (id int PRIMARY KEY, user_id int NOT NULL, CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES b.users(id));`),
		"mysql", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	after, err := goschema.ParseSource(runtime.Annotations(), "schema.go", strings.ReplaceAll(definition, "INT", "BIGINT"))
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, "mysql", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.DeclaredForeignKeys, qt.HasLen, 1)
	sql, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "mysql")
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Not(qt.Contains), "`Base`")
	c.Assert(strings.Count(sql, "DROP FOREIGN KEY `fk_user`"), qt.Equals, 1, qt.Commentf("%s", sql))
	c.Assert(sql, qt.Contains, "REFERENCES `b`.`users`(`id`)")
}

func TestMySQLDoesNotDropANewFieldForeignKeyAroundAReferencedTypeChange(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const parent = `package schema
//ptah:schema:table name="users"
type User struct {
  //ptah:schema:field name="id" type="INT" primary="true"
  ID int
}
`
	const order = `//ptah:schema:table name="orders"
type Order struct {
  //ptah:schema:field name="id" type="INT" primary="true"
  ID int
`
	const newField = `  //ptah:schema:field name="user_id" type="BIGINT" foreign="users(id)"
  UserID int
`
	desired, err := goschema.ParseSource(runtime.Annotations(), "after.go", strings.ReplaceAll(parent, "INT", "BIGINT")+order+newField+"}\n")
	c.Assert(err, qt.IsNil)
	for _, prior := range []struct{ name, source string }{{"a new table", parent}, {"a new column", parent + order + "}\n"}} {
		t.Run(prior.name, func(t *testing.T) {
			c := qt.New(t)
			current, err := goschema.ParseSource(runtime.Annotations(), "before.go", prior.source)
			c.Assert(err, qt.IsNil)
			diff, err := schemadiff.CompareSchemas(c.Context(), &desired, &current, "mysql", runtime)
			c.Assert(err, qt.IsNil)
			sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, "mysql")
			c.Assert(err, qt.IsNil)
			alter, add := strings.Index(sql, "ALTER TABLE `users` MODIFY COLUMN"), strings.Index(sql, "ADD CONSTRAINT `fk_orders_user_id`")
			c.Assert(alter >= 0 && add > alter, qt.IsTrue, qt.Commentf("%s", sql))
			c.Assert(strings.Count(sql, "ADD CONSTRAINT `fk_orders_user_id`"), qt.Equals, 1, qt.Commentf("%s", sql))
			c.Assert(sql, qt.Not(qt.Contains), "DROP FOREIGN KEY")
		})
	}
}

func TestOracleColumnRetypeKeepsForeignKeyTiming(t *testing.T) {
	c := qt.New(t)
	const before = `CREATE TABLE p (id NUMBER(10) PRIMARY KEY); CREATE TABLE c (pid NUMBER(10), CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);`
	sql, err := planColumnDependencies(c, "oracle", before, strings.ReplaceAll(before, "NUMBER(10)", "NUMBER(12)"))
	c.Assert(err, qt.IsNil)
	c.Assert(strings.ToUpper(sql), qt.Contains, "ADD CONSTRAINT C_FK FOREIGN KEY (PID) REFERENCES P (ID) DEFERRABLE INITIALLY DEFERRED")
}

func TestOracleTableViewHandoverRefusesBeforeDDL(t *testing.T) {
	const base = `CREATE TABLE base(id NUMBER(10) PRIMARY KEY); `
	const table = base + `CREATE TABLE v(id NUMBER(10));`
	const view = base + `CREATE VIEW v AS SELECT id FROM base;`
	for _, test := range []struct{ name, before, after string }{{"table to view", table, view}, {"view to table", view, table}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := planColumnDependencies(c, "oracle", test.before, test.after)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err.Error(), qt.Contains, "make the change in two migrations")
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestMySQLCounterKeyTransitions(t *testing.T) {
	for _, test := range []struct {
		name, before, after string
		inOneAlter          []string
		primaryDrops        int
	}{
		{"move primary key off the counter", `CREATE TABLE t(id int NOT NULL AUTO_INCREMENT PRIMARY KEY, code varchar(20) NOT NULL);`,
			`CREATE TABLE t(id int NOT NULL, code varchar(20) NOT NULL, PRIMARY KEY (code));`, []string{"DROP PRIMARY KEY", "ADD PRIMARY KEY (`code`)"}, 1},
		{"move primary key onto the counter", `CREATE TABLE t(id int NOT NULL, code varchar(20) NOT NULL PRIMARY KEY);`,
			`CREATE TABLE t(id int NOT NULL AUTO_INCREMENT PRIMARY KEY, code varchar(20) NOT NULL);`, []string{"DROP PRIMARY KEY", "MODIFY COLUMN `id`", "AUTO_INCREMENT"}, 1},
		{"add counter and composite primary key", `CREATE TABLE t(v int NOT NULL);`,
			`CREATE TABLE t(v int NOT NULL, id int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id, v));`, []string{"ADD COLUMN `id`", "AUTO_INCREMENT", "ADD PRIMARY KEY (`id`, `v`)"}, 0},
		{"drop counter and its unique key", `CREATE TABLE t(v int NOT NULL, id int NOT NULL AUTO_INCREMENT, UNIQUE KEY a(id));`,
			`CREATE TABLE t(v int NOT NULL);`, []string{"DROP INDEX `a`", "DROP COLUMN `id`"}, 0},
		{"replace a composite primary key and drop its trailing column", `CREATE TABLE t(id int NOT NULL AUTO_INCREMENT, created int NOT NULL, PRIMARY KEY (id, created));`,
			`CREATE TABLE t(id int NOT NULL AUTO_INCREMENT, KEY k(id));`, []string{"DROP PRIMARY KEY", "DROP COLUMN `created`", "ADD INDEX `k`"}, 1},
		{"give a counter a primary key while rebuilding the old index", `CREATE TABLE t(id int NOT NULL AUTO_INCREMENT, v int, KEY k(id));`,
			`CREATE TABLE t(id int NOT NULL AUTO_INCREMENT, v int, PRIMARY KEY (id), KEY k(v));`, []string{"ADD PRIMARY KEY (`id`)"}, 0},
		{"replace the only unique key under the counter", `CREATE TABLE t(id int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY sq(seq));`,
			`CREATE TABLE t(id int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY sq(seq, id));`, []string{"DROP INDEX `sq`", "UNIQUE (`seq`, `id`)"}, 0},
		{"make the only key under the counter unique", `CREATE TABLE t(id int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, KEY sq(seq));`,
			`CREATE TABLE t(id int PRIMARY KEY, seq int NOT NULL AUTO_INCREMENT, UNIQUE KEY sq(seq));`, []string{"DROP INDEX `sq`", "UNIQUE (`seq`)"}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := planColumnDependencies(c, "mysql", test.before, test.after)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Count(sql, "DROP PRIMARY KEY"), qt.Equals, test.primaryDrops, qt.Commentf("%s", sql))
			c.Assert(slices.ContainsFunc(strings.Split(sql, ";"), func(statement string) bool {
				return strings.Contains(statement, "ALTER TABLE") && !slices.ContainsFunc(test.inOneAlter, func(fragment string) bool {
					return !strings.Contains(statement, fragment)
				})
			}), qt.IsTrue, qt.Commentf("expected %q in one ALTER TABLE in:\n%s", test.inOneAlter, sql))
		})
	}
}
