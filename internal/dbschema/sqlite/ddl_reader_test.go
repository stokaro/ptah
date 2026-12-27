package sqlite_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dbschema/sqlite"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

func TestReaderKeepsAllExplicitChecks(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	ddl := `CREATE TABLE t (
		a INTEGER,
		b INTEGER CONSTRAINT b_not_null CHECK (b IS NOT NULL)
		          CONSTRAINT hi CHECK (b < 100),
		CONSTRAINT t_not_null CHECK (a > 0 OR b IS NOT NULL)
	)`
	execSQL(t, db, ddl)

	observed, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(observed.Constraints, qt.HasLen, 3)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	exported, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(exported.Constraints, qt.HasLen, 3)
	desired, _, err := sqlschema.Read([]byte(ddl+";"), "sqlite")
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
	without := readSQLiteDesired(t, "CREATE TABLE t (a INTEGER, b INTEGER)")
	diff, err = schemadiff.CompareWithDialect(t.Context(), &without, observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 3)
}

func TestReaderDistinguishesStoredSyntaxFromQuotedTextAndComments(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	execSQL(t, db, `CREATE TABLE "t(" (
		"ɡɪɫɐɜɡɪɫɐɜ" TEXT UNIQUE,
		qty INTEGER CONSTRAINT ck CHECK (qty > 0 /* don't count this ) */),
		-- no autoincrement here, CHECK (see docs)
		note TEXT DEFAULT 'see CHECK (qty < 0)',
		-- total as computed
		total INTEGER AS /* expression */ (qty * 2) STORED,
		id INTEGER PRIMARY KEY
	) WITHOUT
	ROWID`)
	execSQL(t, db, `CREATE INDEX [where]
	ON "t(" (lower(note)) /* where it's hot */ WHERE qty > 5`)

	observed, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	check := findConstraint(observed.Constraints, "ck")
	c.Assert(check, qt.IsNotNil)
	c.Assert(*check.CheckClause, qt.Equals, "qty > 0 /* don't count this ) */")
	c.Assert(observed.Constraints, qt.HasLen, 3)
	index := findIndex(observed.Indexes, "where")
	c.Assert(index, qt.IsNotNil)
	c.Assert(index.Condition, qt.Equals, "qty > 5")
	c.Assert(index.Parts, qt.HasLen, 1)
	c.Assert(index.Parts[0].Expr, qt.Equals, "lower(note)")
}

func TestReaderPairsDistinctUnnamedConstraints(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	statements := []string{
		"CREATE TABLE users (tenant_id INT, id INT, PRIMARY KEY (tenant_id, id))",
		"CREATE TABLE projects (tenant_id INT, id INT, PRIMARY KEY (tenant_id, id))",
		`CREATE TABLE tasks (
			id INTEGER PRIMARY KEY, tenant_id INT, user_id INT, project_id INT,
			b TEXT CHECK (length(b) > 1),
			CHECK (b <> 'empty'), CHECK (b <> 'missing'),
			UNIQUE(tenant_id, id),
			FOREIGN KEY (tenant_id, user_id) REFERENCES users (tenant_id, id),
			FOREIGN KEY (tenant_id, project_id) REFERENCES projects (tenant_id, id)
		)`,
	}
	for _, statement := range statements {
		execSQL(t, db, statement)
	}
	reader := sqlite.NewSQLiteReader(db, "main")
	observed, err := reader.ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	exported, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(exported.Constraints, qt.HasLen, 6)
	desired := readSQLiteDesired(t, statements...)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
}

func TestUnnamedTableConstraintRollsBack(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	const original = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)"
	const updated = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, CHECK(n > 0), UNIQUE(n))"
	execSQL(t, db, original)
	reader := sqlite.NewSQLiteReader(db, "main")
	observed, err := reader.ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	desired := readSQLiteDesired(t, updated)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, observed, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	got, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Dialect: "sqlite", Capabilities: capability.ForDialect("sqlite"),
		CurrentSchema: observed, DesiredSchema: &desired, Diff: diff,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(got.Forward.Nodes, qt.Not(qt.HasLen), 0)
	c.Assert(got.Reverse.Nodes, qt.Not(qt.HasLen), 0)
	up, err := builtin.RenderSQL("sqlite", got.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	down, err := builtin.RenderSQL("sqlite", got.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	execSQL(t, db, up)
	execSQL(t, db, down)
	reverted, err := reader.ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(reverted.Constraints, qt.DeepEquals, observed.Constraints)
}

func TestReaderHoldsTablesWhenKeyClausesWouldBeLost(t *testing.T) {
	tests := []struct {
		column string
		clause string
	}{
		{column: "n TEXT UNIQUE ON CONFLICT REPLACE", clause: "ON CONFLICT"},
		{column: "n TEXT NOT NULL ON /* policy */ CONFLICT IGNORE", clause: "ON CONFLICT"},
		{column: "n TEXT, UNIQUE(n COLLATE NOCASE)", clause: "COLLATE"},
		{column: "n INTEGER PRIMARY KEY DESC", clause: "PRIMARY KEY DESC"},
	}
	for _, test := range tests {
		t.Run(test.column, func(t *testing.T) {
			c := qt.New(t)
			db := openMemoryDB(t)
			execSQL(t, db, "CREATE TABLE guarded ("+test.column+")")
			execSQL(t, db, "CREATE TABLE plain (n TEXT COLLATE NOCASE, m TEXT DEFAULT 'ON CONFLICT')")
			observed, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(observed.Tables, qt.HasLen, 1)
			c.Assert(observed.Tables[0].Name, qt.Equals, "plain")
			c.Assert(observed.UnreadTables, qt.HasLen, 1)
			c.Assert(observed.UnreadTables[0].Identity.Name.Source, qt.Equals, "guarded")
			c.Assert(observed.UnreadTables[0].Reason, qt.Contains, test.clause)
			desired := readSQLiteDesired(t, "CREATE TABLE guarded (n TEXT, added INTEGER)")
			runtime, err := builtin.New()
			c.Assert(err, qt.IsNil)
			_, err = schemadiff.CompareWithDialect(t.Context(), &desired, observed, "sqlite", runtime)
			c.Assert(err, qt.ErrorMatches, ".*guarded.*"+test.clause+".*")
		})
	}
}

func readSQLiteDesired(t *testing.T, statements ...string) schemamodel.Database {
	t.Helper()
	c := qt.New(t)
	model, _, err := sqlschema.Read([]byte(strings.Join(statements, ";")+";"), "sqlite")
	c.Assert(err, qt.IsNil)
	return model
}
