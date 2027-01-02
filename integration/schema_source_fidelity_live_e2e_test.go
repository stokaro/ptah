//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

func TestMySQLSchemaSourceRoutineTypesConvergeLiveE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	target, _, db := languageDatabase(c, ctx, dbtarget.MySQLAdmin)
	const declarations = `CREATE FUNCTION conversions(a DECIMAL(10, 2), b DECIMAL, c CHAR, d BIT, e BINARY,
	f ENUM('a', 'b c'), g VARCHAR( 20 ), h INT SIGNED, i DATETIME(0), j YEAR(4), k FLOAT(10), l FLOAT4,
	m FLOAT8, n TEXT(100), o LONG, p CHAR VARYING(10), q SERIAL) RETURNS DECIMAL(10, 2) DETERMINISTIC RETURN a;
CREATE PROCEDURE prices(IN p DECIMAL(10, 2), IN name CHAR) SELECT p, name;
CREATE FUNCTION label(a VARCHAR(20)) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT(a, 'x');
CREATE FUNCTION latin_label(a VARCHAR(20)) RETURNS VARCHAR(20) CHARACTER SET 'latin1' DETERMINISTIC RETURN CONCAT(a, 'x');
`
	schema := writeSQLSchema(c, declarations)
	applied, err := runPtahNativeWithError("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
	assertSourceSynced(c, target, schema)

	// SHOW CREATE is where mysqldump gets its routine declaration, including
	// the default CHARSET on the return type that the file above leaves out.
	var name, mode, definition, clientCharset, connectionCollation, databaseCollation string
	c.Assert(db.QueryRowContext(ctx, "SHOW CREATE FUNCTION label").Scan(
		&name, &mode, &definition, &clientCharset, &connectionCollation, &databaseCollation), qt.IsNil)
	c.Assert(definition, qt.Contains, "CHARSET")
	dump := strings.Replace(declarations,
		"CREATE FUNCTION label(a VARCHAR(20)) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT(a, 'x');",
		"\n/*!50003 SET @saved_sql_mode = @@sql_mode */;\n"+
			"/*!50003 SET sql_mode = '"+mode+"' */;\nDELIMITER ;;\n"+definition+" ;;\nDELIMITER ;\n"+
			"/*!50003 SET sql_mode = @saved_sql_mode */;", 1)
	assertSourceSynced(c, target, writeSQLSchema(c, dump))

	changed := strings.Replace(declarations, "RETURNS DECIMAL(10, 2)", "RETURNS DECIMAL(12, 2)", 1)
	plan, err := runPtahNativeWithError("schema", "apply", "--db-url", target, "--schema-file", writeSQLSchema(c, changed), "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", plan))
	c.Assert(plan, qt.Contains, "decimal(12, 2)")
}

func TestMySQLSchemaSourceDumpTriggersConvergeLiveE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	target, _, db := languageDatabase(c, ctx, dbtarget.MySQLAdmin)
	const table = "CREATE TABLE t (id int PRIMARY KEY, n int, note varchar(32));"
	const trigger = "TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN /* fill */ SET NEW.n = 1; SET NEW.note = '*/5'; END"
	_, err := db.ExecContext(ctx, table)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(ctx, "CREATE "+trigger)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(ctx, "CREATE SQL SECURITY INVOKER VIEW v AS SELECT id FROM t")
	c.Assert(err, qt.IsNil)
	dump := table + "\nDELIMITER ;;\n/*!50003 CREATE*/ /*!50017 DEFINER=`app owner`@`localhost`*/ /*!50003 " + trigger + " */;;\nDELIMITER ;\n" +
		"/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER=`app owner`@`localhost` SQL SECURITY INVOKER */ /*!50001 VIEW v AS SELECT id FROM t */;"
	assertSourceSynced(c, target, writeSQLSchema(c, dump))
	var note string
	_, err = db.ExecContext(ctx, "INSERT INTO t(id) VALUES (10)")
	c.Assert(err, qt.IsNil)
	c.Assert(db.QueryRowContext(ctx, "SELECT note FROM t WHERE id = 10").Scan(&note), qt.IsNil)
	c.Assert(note, qt.Equals, "*/5")
}

func TestPostgresSchemaSourceLineCommentsConvergeLiveE2E(t *testing.T) {
	c := qt.New(t)
	target, _ := scratchReplayDatabase(c)
	const declarations = `CREATE TABLE t (a int, b int);
CREATE INDEX i ON t (
  a, -- tenant
  b  -- created
);
CREATE FUNCTION f(a int, -- first
  b int -- second
) RETURNS int -- the count
LANGUAGE SQL SET search_path = pg_catalog -- pin
AS $$ SELECT a + b $$;
CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW WHEN (NEW.a > 0 -- positive
) EXECUTE FUNCTION tf();
`
	schema := writeSQLSchema(c, declarations)
	out, err := runPtahNativeWithError("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Not(qt.Contains), "-- positive")
	assertSourceSynced(c, target, schema)
}

func TestPostgresSchemaSourceResolvesIndexesAndSequencesLiveE2E(t *testing.T) {
	c := qt.New(t)
	target, _ := scratchReplayDatabase(c)
	const declarations = `CREATE TABLE public.reference (id int);
CREATE INDEX i ON public.reference(id);
CREATE SCHEMA "app$prod";
SET search_path TO "app$prod", public;
CREATE SEQUENCE s;
CREATE TABLE items (id bigint DEFAULT nextval('s'::regclass), CONSTRAINT items_pkey PRIMARY KEY (id));
CREATE INDEX i ON items(id);
DROP INDEX i;
ALTER TABLE items DROP CONSTRAINT items_pkey;
`
	schema := writeSQLSchema(c, declarations)
	out, err := runPtahNativeWithError("schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(readScopeValue(c, target, `SELECT concat_ws(' ',
		to_regclass('public.i') IS NOT NULL,
		to_regclass('"app$prod".i') IS NULL,
		(SELECT attnotnull FROM pg_attribute WHERE attrelid = '"app$prod".items'::regclass AND attname = 'id'))`),
		qt.Equals, "t t t")
	declaredSchemaExec(c, target, `INSERT INTO "app$prod".items DEFAULT VALUES;`)
	c.Assert(readScopeValue(c, target, `SELECT id::text FROM "app$prod".items`), qt.Equals, "1")
	assertSourceSynced(c, target, schema)
}

func TestMySQLSchemaSourceKeepsConstraintNamespacesLiveE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		statements []string
	}{
		{"check and index drops", dbtarget.MySQLAdmin, []string{
			"CREATE TABLE p (id int PRIMARY KEY)",
			"CREATE TABLE c (id int PRIMARY KEY, a int, b int, n int CHECK (n > 0), KEY fk_a (a), KEY other (a, b), KEY x (b), CONSTRAINT x CHECK (b >= 0), CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES p(id))",
			"ALTER TABLE c MODIFY n BIGINT CHECK (n > 1)",
			"ALTER TABLE c DROP INDEX fk_a",
			"ALTER TABLE c DROP CHECK x",
		}},
		{"column foreign key", dbtarget.MariaDBAdmin, []string{
			"CREATE TABLE p (id int PRIMARY KEY)",
			"CREATE TABLE c (id int PRIMARY KEY, a int REFERENCES p(id))",
			"ALTER TABLE c MODIFY a int NOT NULL",
		}},
		{"primary key nullability", dbtarget.MySQLAdmin, []string{
			"CREATE TABLE c (a int PRIMARY KEY, b int)",
			"ALTER TABLE c DROP PRIMARY KEY",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			target, _, db := languageDatabase(c, ctx, test.engine)
			for _, statement := range test.statements {
				_, err := db.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			assertSourceSynced(c, target, writeSQLSchema(c, strings.Join(test.statements, ";\n")+";"))
		})
	}
}

func TestSQLServerComputedColumnConstraintsLiveE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	_, _, db := languageDatabase(c, ctx, dbtarget.SQLServer)
	const columns = `CREATE TABLE t (
	a int NOT NULL,
	b AS (a * 2) PERSISTED UNIQUE,
	c AS (a * 3) PERSISTED NOT NULL PRIMARY KEY,
	d AS (a * 4) PERSISTED CONSTRAINT positive_d CHECK (d > 0)
);`
	schema := writeSQLSchema(c, columns)
	rendered := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "render", "--dialect", "sqlserver", "--schema-file", schema)
	c.Assert(rendered.ExitCode, qt.Equals, 0, historyComment(rendered))
	for _, statement := range sqlutil.SplitStatementsWithCommentsForDialect(rendered.Stdout, platform.SQLServer) {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	var constraints int
	c.Assert(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sys.objects WHERE parent_object_id = OBJECT_ID('dbo.t') AND type IN ('PK', 'UQ', 'C')").
		Scan(&constraints), qt.IsNil)
	c.Assert(constraints, qt.Equals, 3)

	const models = `package models
//ptah:schema:table name="totals"
type Totals struct {
	//ptah:schema:field name="a" type="INT" not_null
	A int
	//ptah:schema:field name="b" type="INT" generated="a * 2" generated_kind="STORED" unique
	B int
	//ptah:schema:field name="c" type="INT" generated="a * 3" generated_kind="STORED" primary
	C int
	//ptah:schema:field name="d" type="INT" generated="a * 4" generated_kind="STORED" check="d > 0"
	D int
}
`
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "model.go"), []byte(models), 0o600), qt.IsNil)
	goSQL, err := runPtahNativeWithError("schema", "render", "--dialect", "sqlserver", "--root-dir", dir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", goSQL))
	c.Check(goSQL, qt.Contains, "UNIQUE")
	c.Check(goSQL, qt.Contains, "PRIMARY KEY")
	c.Check(goSQL, qt.Contains, "CHECK")
}

func assertSourceSynced(c *qt.C, target, path string) {
	c.Helper()
	out, err := runPtahNativeWithError("schema", "apply", "--db-url", target, "--schema-file", path, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "Schema is synced")
}
