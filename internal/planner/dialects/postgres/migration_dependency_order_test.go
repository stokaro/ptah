package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func readDependencySchema(c *qt.C, runtime *engine.Runtime, sql string) schemamodel.Database {
	c.Helper()
	declared, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	return declared
}

func assertDependencyOrder(c *qt.C, sql string, fragments ...string) {
	c.Helper()
	remaining := sql
	for _, fragment := range fragments {
		position := strings.Index(remaining, fragment)
		c.Assert(position >= 0, qt.IsTrue, qt.Commentf("missing %q out of the expected order in:\n%s", fragment, sql))
		remaining = remaining[position+len(fragment):]
	}
}

func TestPostgresDependencyPlanOrder(t *testing.T) {
	const parent = `CREATE TABLE parent (id int PRIMARY KEY, code int NOT NULL); CREATE TABLE child (cid int PRIMARY KEY);`
	const parts = `CREATE TABLE p (n int) PARTITION BY RANGE (n); `
	const firstPart = `CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (1) TO (10); `
	const triggerTable = `CREATE TABLE t (n int); CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;`
	const triggerWhen = `CREATE TRIGGER timing BEFORE UPDATE ON t FOR EACH ROW WHEN (NEW.n > 0) EXECUTE FUNCTION f();`
	const triggerOf = `CREATE TRIGGER timing BEFORE UPDATE OF n ON t FOR EACH ROW EXECUTE FUNCTION f();`
	const viewBase = `CREATE TABLE base(id int PRIMARY KEY); `
	for _, test := range []struct {
		name, before, after string
		sqlOrder            []string
	}{
		{"serial owner before a reader downstream of a foreign key cycle", "", `
CREATE TABLE a_audit (id bigint PRIMARY KEY, n bigint DEFAULT nextval('m_order_id_seq'));
CREATE TABLE m_order (id bigserial PRIMARY KEY, item_id bigint);
CREATE TABLE n_item (id bigint PRIMARY KEY, order_id bigint REFERENCES m_order(id));
ALTER TABLE m_order ADD CONSTRAINT fk_item FOREIGN KEY (item_id) REFERENCES n_item(id);`,
			[]string{`CREATE TABLE "m_order"`, `CREATE TABLE "a_audit"`}},
		{"new column foreign key after its unique constraint", parent,
			`CREATE TABLE parent (id int PRIMARY KEY, code int NOT NULL, CONSTRAINT parent_code_uq UNIQUE (code)); CREATE TABLE child (cid int PRIMARY KEY, pc int REFERENCES parent(code));`,
			[]string{`ADD COLUMN "pc"`, `ADD CONSTRAINT "parent_code_uq"`, `FOREIGN KEY ("pc")`}},
		{"new column foreign key after its unique index", parent, parent +
			`CREATE UNIQUE INDEX parent_code_uq ON parent(code); ALTER TABLE child ADD COLUMN pc int REFERENCES parent(code);`,
			[]string{`ADD COLUMN "pc"`, `CREATE UNIQUE INDEX IF NOT EXISTS "parent_code_uq"`, `FOREIGN KEY ("pc")`}},
		{"detach sequence before dropping owner column", `CREATE TABLE t (id int, n int); CREATE SEQUENCE s OWNED BY t.n;`,
			`CREATE TABLE t (id int); CREATE SEQUENCE s;`, []string{`ALTER SEQUENCE "s" OWNED BY NONE`, `DROP COLUMN "n"`}},
		{"detach sequence before dropping owner table", `CREATE TABLE t (id int, n int); CREATE SEQUENCE s OWNED BY t.n;`,
			`CREATE SEQUENCE s;`, []string{`ALTER SEQUENCE "s" OWNED BY NONE`, `DROP TABLE`}},
		{"explicitly detach a sequence with a surviving owner", `CREATE TABLE t (n int); CREATE SEQUENCE s OWNED BY t.n;`,
			`CREATE TABLE t (n int); CREATE SEQUENCE s OWNED BY NONE;`, []string{`ALTER SEQUENCE "s" OWNED BY NONE`}},
		{"trigger UPDATE OF goes around a retype", triggerTable + triggerOf,
			strings.Replace(triggerTable, "n int", "n bigint", 1) + triggerOf, []string{`DROP TRIGGER "timing"`, `ALTER COLUMN "n" TYPE`, `CREATE TRIGGER "timing"`}},
		{"trigger WHEN goes around a retype", triggerTable + triggerWhen,
			strings.Replace(triggerTable, "n int", "n bigint", 1) + triggerWhen, []string{`DROP TRIGGER "timing"`, `ALTER COLUMN "n" TYPE`, `CREATE TRIGGER "timing"`}},
		{"removed trigger goes before a retype", triggerTable + triggerOf,
			strings.Replace(triggerTable, "n int", "n bigint", 1), []string{`DROP TRIGGER IF EXISTS "timing"`, `ALTER COLUMN "n" TYPE`}},
		{"replace a partition over the same bounds", parts + firstPart, parts + strings.Replace(firstPart, "p1", "p2", 1),
			[]string{`DETACH PARTITION "p1"`, `CREATE TABLE "p2"`, `DROP TABLE`}},
		{"replace a view with a materialized view", viewBase + `CREATE VIEW v AS SELECT id FROM base;`,
			viewBase + `CREATE MATERIALIZED VIEW v AS SELECT id FROM base;`, []string{`DROP VIEW`, `CREATE MATERIALIZED VIEW`}},
		{"replace a materialized view with a view", viewBase + `CREATE MATERIALIZED VIEW v AS SELECT id FROM base;`,
			viewBase + `CREATE VIEW v AS SELECT id FROM base;`, []string{`DROP MATERIALIZED VIEW`, `CREATE VIEW`}},
		{"replace an enum with a domain", `CREATE TYPE state AS ENUM ('ready');`,
			`CREATE DOMAIN state AS text;`, []string{`DROP TYPE`, `CREATE DOMAIN`}},
		{"replace a function with a procedure", `CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT x';`,
			`CREATE PROCEDURE f(x integer) LANGUAGE sql AS 'SELECT x';`, []string{`DROP FUNCTION`, `CREATE PROCEDURE`}},
		{"replace an index with a table", viewBase + `CREATE INDEX probe ON base(id);`,
			viewBase + `CREATE TABLE probe(id int);`, []string{`DROP INDEX`, `CREATE TABLE`}},
		{"add the source of a generated column first", `CREATE TABLE t (id int);`,
			`CREATE TABLE t (id int, g int GENERATED ALWAYS AS (source + 1) STORED, source int);`, []string{`ADD COLUMN "source"`, `ADD COLUMN "g"`}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			before := readDependencySchema(c, runtime, test.before)
			after := readDependencySchema(c, runtime, test.after)
			diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			sql, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "postgres")
			c.Assert(err, qt.IsNil)
			assertDependencyOrder(c, sql, test.sqlOrder...)
		})
	}
}

func TestPostgresRoutinePlacementUsesSessionSchema(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired := readDependencySchema(c, runtime, `CREATE TABLE z_counters(id int); CREATE FUNCTION next_no() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM app.z_counters'; CREATE TABLE orders(id bigint DEFAULT app.next_no());`)
	semantics := identifier.ForDialect("postgres")
	semantics.DefaultSchema, semantics.SearchPath = "app", []string{"app"}
	diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, &catalog.Database{}, &config.CompareOptions{Dialect: "postgres", IdentifierSemantics: &semantics}, runtime)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "postgres")
	c.Assert(err, qt.IsNil)
	assertDependencyOrder(c, sql, `CREATE TABLE "z_counters"`, `CREATE FUNCTION "next_no"`, `CREATE TABLE "orders"`)
}

func TestPostgresOnlineAlterValidatesPartitionForeignKeyOnAdd(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	before := readDependencySchema(c, runtime, "")
	after := readDependencySchema(c, runtime, `CREATE TABLE p (id int PRIMARY KEY); CREATE TABLE c (n int, CONSTRAINT positive CHECK (n > 0), CONSTRAINT c_fk FOREIGN KEY (n) REFERENCES p(id)) PARTITION BY RANGE (n);`)
	diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), runtime, diff, "postgres", planext.Options{OnlineAlter: true, Capabilities: capability.Postgres16()})
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `ADD CONSTRAINT "c_fk" FOREIGN KEY`)
	c.Assert(sql, qt.Not(qt.Contains), `VALIDATE CONSTRAINT "c_fk"`)
	c.Assert(sql, qt.Contains, `VALIDATE CONSTRAINT "positive"`)
}

func TestPostgresViewKindHandoverRefusesWhileAnotherViewReadsIt(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const base = `CREATE TABLE base(id int PRIMARY KEY); `
	const reader = `CREATE VIEW r AS SELECT id FROM v; `
	before := readDependencySchema(c, runtime, base+`CREATE VIEW v AS SELECT id FROM base; `+reader)
	after := readDependencySchema(c, runtime, base+`CREATE MATERIALIZED VIEW v AS SELECT id FROM base; `+reader)
	diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "postgres")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, "ahead of creating materialized view")
	c.Assert(sql, qt.Equals, "")
}
