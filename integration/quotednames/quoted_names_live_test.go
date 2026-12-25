//go:build integration

// Package quotednames_test holds objects stored under names with quote
// characters beside their namesakes without them, on a real server, and plans
// against them. Only the server says which object a statement named.
package quotednames_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrator"
)

// engineSchema is one engine's schema of plain names and the namesakes of them.
type engineSchema struct {
	name string
	// open returns the URL of a new, empty database.
	open func(c *qt.C) string
	// plain creates the objects of the plain names, and namesakes the ones
	// stored under a quoted form of them.
	plain     []string
	namesakes []string
	// separator joins plain into the desired-state file.
	separator string
}

func engineSchemas() []engineSchema {
	postgres := []string{
		"CREATE TABLE users (id int PRIMARY KEY, email varchar(50), qty int, CONSTRAINT qty_ck CHECK (qty > 0))",
		"CREATE TABLE orders (id int PRIMARY KEY, user_id int, CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id))",
		"CREATE INDEX idx ON users (email)",
		"ALTER TABLE users ENABLE ROW LEVEL SECURITY",
		"CREATE POLICY p ON users USING (true)",
		"CREATE FUNCTION trg() RETURNS trigger LANGUAGE plpgsql AS 'begin return new; end'",
		"CREATE TRIGGER t1 BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION trg()",
	}
	mysqlFamily := []string{
		"CREATE TABLE users (id int PRIMARY KEY, email varchar(50), qty int, CONSTRAINT qty_ck CHECK (qty > 0))",
		"CREATE TABLE orders (id int PRIMARY KEY, user_id int, CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id))",
		"CREATE INDEX idx ON users (email)",
		"CREATE TRIGGER t1 BEFORE INSERT ON users FOR EACH ROW SET NEW.qty = NEW.qty",
	}
	mysqlNamesakes := []string{
		"ALTER TABLE users ADD COLUMN `\"email\"` varchar(50), ADD COLUMN `[email]` varchar(50), ADD COLUMN ```email``` varchar(50)",
		"ALTER TABLE users ADD CONSTRAINT `\"qty_ck\"` CHECK (qty > 1)",
		"CREATE INDEX `\"idx\"` ON users (`\"email\"`)",
		"CREATE INDEX `[idx]` ON users (`[email]`)",
		"ALTER TABLE orders ADD COLUMN `\"user_id\"` int, ADD CONSTRAINT `\"fk\"` FOREIGN KEY (`\"user_id\"`) REFERENCES users (id)",
		"CREATE TRIGGER `\"t1\"` BEFORE INSERT ON users FOR EACH ROW SET NEW.qty = NEW.qty",
		"CREATE TABLE `\"orders\"` (id int PRIMARY KEY)",
		"CREATE TABLE `[users]` (id int PRIMARY KEY)",
		"CREATE TABLE `\"o\"` (`[c]` int PRIMARY KEY, c int)",
	}
	return []engineSchema{
		{
			name: "PostgreSQL", open: serverDatabase(dbtarget.PostgreSQL), separator: ";\n",
			plain: postgres,
			namesakes: []string{
				`ALTER TABLE users ADD COLUMN """email""" varchar(50), ADD COLUMN "[email]" varchar(50), ADD COLUMN "` + "`email`" + `" varchar(50)`,
				`ALTER TABLE users ADD CONSTRAINT """qty_ck""" CHECK (qty > 1)`,
				`CREATE INDEX """idx""" ON users ("""email""")`,
				`CREATE INDEX "[idx]" ON users ("[email]")`,
				`CREATE POLICY """p""" ON users USING (false)`,
				`CREATE TRIGGER """t1""" BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION trg()`,
				`ALTER TABLE orders ADD COLUMN """user_id""" int CONSTRAINT """fk""" REFERENCES users (id)`,
				`CREATE TABLE """orders""" (id int PRIMARY KEY)`,
				`ALTER TABLE """orders""" ENABLE ROW LEVEL SECURITY`,
				`CREATE POLICY p ON """orders""" USING (true)`,
				`CREATE TABLE "[users]" (id int PRIMARY KEY)`,
				`CREATE TABLE """o""" ("[c]" int PRIMARY KEY, c int)`,
			},
		},
		{name: "MySQL", open: serverDatabase(dbtarget.MySQLAdmin), separator: ";\n", plain: mysqlFamily, namesakes: mysqlNamesakes},
		{name: "MariaDB", open: serverDatabase(dbtarget.MariaDBAdmin), separator: ";\n", plain: mysqlFamily, namesakes: mysqlNamesakes},
		{
			name: "SQLite", open: sqliteDatabase, separator: ";\n",
			plain: []string{
				"CREATE TABLE users (id integer PRIMARY KEY, email text, qty int, CONSTRAINT qty_ck CHECK (qty > 0))",
				"CREATE TABLE orders (id int PRIMARY KEY, user_id int REFERENCES users (id))",
				"CREATE INDEX idx ON users (email)",
				"CREATE TRIGGER t1 BEFORE INSERT ON users BEGIN SELECT 1; END",
			},
			namesakes: []string{
				`ALTER TABLE users ADD COLUMN """email""" text`,
				`ALTER TABLE users ADD COLUMN "[email]" text`,
				`ALTER TABLE users ADD COLUMN "` + "`email`" + `" text`,
				`CREATE INDEX """idx""" ON users ("""email""")`,
				`CREATE INDEX "[idx]" ON users ("[email]")`,
				`CREATE TRIGGER """t1""" BEFORE INSERT ON users BEGIN SELECT 1; END`,
				`CREATE TABLE """orders""" (id int PRIMARY KEY)`,
				`CREATE TABLE "[users]" (id int PRIMARY KEY)`,
				`CREATE TABLE """o""" ("[c]" int PRIMARY KEY, c int)`,
			},
		},
		{
			// SQL Server's planner drops no column, so users takes no namesake
			// column here.
			name: "SQL Server", open: serverDatabase(dbtarget.SQLServer), separator: "\nGO\n",
			plain: []string{
				"CREATE TABLE users (id int PRIMARY KEY, email varchar(50), qty int, CONSTRAINT qty_ck CHECK (qty > 0))",
				"CREATE TABLE orders (id int PRIMARY KEY, user_id int, CONSTRAINT fk FOREIGN KEY (user_id) REFERENCES users (id))",
				"CREATE INDEX idx ON users (email)",
				"CREATE TRIGGER t1 ON users AFTER INSERT AS SELECT 1",
				"CREATE SEQUENCE dbo.seq;",
			},
			namesakes: []string{
				`ALTER TABLE users ADD CONSTRAINT ["qty_ck"] CHECK (qty > 1)`,
				`CREATE INDEX ["idx"] ON users (email)`,
				`CREATE INDEX [[idx]]] ON users (email)`,
				`CREATE TRIGGER ["t1"] ON users AFTER INSERT AS SELECT 2`,
				`CREATE TABLE ["orders"] (id int PRIMARY KEY)`,
				`CREATE TABLE [[users]]] (id int PRIMARY KEY)`,
				`CREATE TABLE ["o"] ([[c]]] int PRIMARY KEY, c int)`,
				`CREATE SEQUENCE dbo.[[seq]]]`,
			},
		},
	}
}

// sqliteDatabase returns the URL of a SQLite file of its own.
func sqliteDatabase(c *qt.C) string {
	c.Helper()
	return "sqlite://" + filepath.Join(c.TempDir(), "names.db")
}

// serverDatabase returns an open for engine that creates a database of its own
// on the engine's server and drops it when the test ends.
func serverDatabase(engine dbtarget.Engine) func(c *qt.C) string {
	return func(c *qt.C) string {
		c.Helper()
		adminURL := dbtarget.URL(c, engine)
		admin, err := dbschema.ConnectToDatabase(c.Context(), adminURL)
		c.Assert(err, qt.IsNil)
		name := fmt.Sprintf("ptah_quoted_names_%d", time.Now().UnixNano())
		quoted := sqlident.Quote(admin.Info().Dialect, name)
		_, err = admin.ExecContext(c.Context(), "CREATE DATABASE "+quoted)
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, dropErr := admin.ExecContext(ctx, dropStatement(admin.Info().Dialect, quoted))
			c.Check(dropErr, qt.IsNil)
			dbschema.CloseAndWarn(admin)
		})

		if platform.NormalizeDialect(admin.Info().Dialect) != platform.SQLServer {
			return withDatabasePath(c, adminURL, name)
		}
		parsed, err := url.Parse(adminURL)
		c.Assert(err, qt.IsNil)
		query := parsed.Query()
		query.Set("database", name)
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}
}

// withDatabasePath replaces the database a URL names. It works on the text, as
// a MySQL URL with tcp(host:port) is not one net/url parses.
func withDatabasePath(c *qt.C, rawURL, database string) string {
	c.Helper()
	base, query, hasQuery := strings.Cut(rawURL, "?")
	slash := strings.LastIndex(base, "/")
	c.Assert(slash >= 0, qt.IsTrue)
	replaced := base[:slash+1] + database
	if hasQuery {
		return replaced + "?" + query
	}
	return replaced
}

func dropStatement(dialect, quoted string) string {
	switch platform.NormalizeDialect(dialect) {
	case platform.Postgres:
		return "DROP DATABASE IF EXISTS " + quoted + " WITH (FORCE)"
	case platform.SQLServer:
		return "ALTER DATABASE " + quoted + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + quoted
	default:
		return "DROP DATABASE IF EXISTS " + quoted
	}
}

// build connects to a new database of schema and runs statements on it.
func build(c *qt.C, ctx context.Context, address string, statements []string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(ctx, address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	for _, statement := range statements {
		_, err := conn.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
	return conn
}

// storedNames lists the tables, columns, indexes, constraints, triggers and
// feature objects conn's database holds, by the names it stores them under.
// Primary keys are left out, since a server names one its own way.
func storedNames(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	read, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	var names []string
	for _, table := range read.Tables {
		names = append(names, "table "+table.Name)
		for _, column := range table.Columns {
			names = append(names, "column "+table.Name+"."+column.Name)
		}
	}
	for _, index := range read.Indexes {
		if !index.IsPrimary {
			names = append(names, "index "+index.TableName+"."+index.Name)
		}
	}
	for _, constraint := range read.Constraints {
		if constraint.Type != "PRIMARY KEY" {
			names = append(names, "constraint "+constraint.TableName+"."+constraint.Name)
		}
	}
	for _, trigger := range read.Triggers {
		names = append(names, "trigger "+trigger.Table+"."+trigger.Name)
	}
	for _, sequence := range read.Sequences {
		names = append(names, "sequence "+sequence.Schema+"."+sequence.Name)
	}
	objects, err := read.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	for _, object := range objects {
		names = append(names, fmt.Sprintf("%s %s", object.Ref.Kind, object.Ref.Name.Source))
	}
	slices.Sort(names)
	return names
}

// plan plans conn against the desired state of options.
func plan(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, options atlasschema.ApplyOptions) []string {
	c.Helper()
	options.Runtime = must.Must(builtin.New())
	planned, err := atlasschema.PlanApply(ctx, conn, options)
	c.Assert(err, qt.IsNil)
	statements, err := planned.Statements()
	c.Assert(err, qt.IsNil)
	return statements
}

func apply(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) {
	c.Helper()
	err := atlasschema.ApplyStatements(ctx, conn, migrator.MigrationTxModeAll, statements)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", strings.Join(statements, "\n")))
}

func desiredFile(c *qt.C, ctx context.Context, conn *dbschema.DatabaseConnection, body string) atlasschema.ApplyOptions {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	runtime := builtintest.Runtime()
	desired, err := schemafile.LoadPath(ctx, path, schemafile.Options{
		YAML: runtime.YAML(), SQL: runtime.SQL(), HCL: runtime.HCL(), Dialect: conn.Info().Dialect,
	})
	c.Assert(err, qt.IsNil)
	return atlasschema.ApplyOptions{Desired: desired}
}

// A plan against the schema of plain names drops every namesake by its stored
// name. The plain objects and their rows stay, and a second plan is empty. Named
// without its quotes, a namesake's drop removed the plain object instead
// (stokaro/ptah#7752).
func TestDroppingNamesakes_HappyPath(t *testing.T) {
	for _, schema := range engineSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			conn := build(c, ctx, schema.open(c), slices.Concat(schema.plain, schema.namesakes,
				[]string{"INSERT INTO users (id, email, qty) VALUES (1, 'real@x', 5)"}))
			plainOnly := build(c, ctx, schema.open(c), schema.plain)
			desired := desiredFile(c, ctx, conn, strings.Join(schema.plain, schema.separator)+schema.separator)

			apply(c, ctx, conn, plan(c, ctx, conn, desired))

			c.Assert(storedNames(c, ctx, conn), qt.DeepEquals, storedNames(c, ctx, plainOnly))
			var email string
			c.Assert(conn.QueryRowContext(ctx, "SELECT email FROM users WHERE id = 1").Scan(&email), qt.IsNil)
			c.Assert(email, qt.Equals, "real@x")
			c.Assert(plan(c, ctx, conn, desired), qt.HasLen, 0)
		})
	}
}

// A database copied from one holding namesakes holds the same names, and a
// second plan is empty. A create statement that drops the quotes of a name
// declares the plain one twice.
func TestCopyingNamesakes_HappyPath(t *testing.T) {
	for _, schema := range engineSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			sourceURL := schema.open(c)
			source := build(c, ctx, sourceURL, slices.Concat(schema.plain, schema.namesakes))
			target := build(c, ctx, schema.open(c), nil)
			options := atlasschema.ApplyOptions{ToURLs: []string{sourceURL}}

			apply(c, ctx, target, plan(c, ctx, target, options))

			c.Assert(storedNames(c, ctx, target), qt.DeepEquals, storedNames(c, ctx, source))
			c.Assert(plan(c, ctx, target, options), qt.HasLen, 0)
		})
	}
}

// A new default for the column stored as [a] alters that column, and the
// column a keeps its own. Named without its brackets, the statement replaced
// the default of a.
func TestChangingASQLServerNamesakesDefault_HappyPath(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	conn := build(c, ctx, serverDatabase(dbtarget.SQLServer)(c),
		[]string{"CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT 1, [[a]]] int DEFAULT 2)"})
	desired := desiredFile(c, ctx, conn, "CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT 1, [[a]]] int DEFAULT 5);\n")

	apply(c, ctx, conn, plan(c, ctx, conn, desired))

	var plain, bracketed int
	c.Assert(conn.QueryRowContext(ctx, "INSERT INTO t (id) OUTPUT inserted.a, inserted.[[a]]] VALUES (1)").
		Scan(&plain, &bracketed), qt.IsNil)
	c.Assert([]int{plain, bracketed}, qt.DeepEquals, []int{1, 5})
	c.Assert(plan(c, ctx, conn, desired), qt.HasLen, 0)
}
