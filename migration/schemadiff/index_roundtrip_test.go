package schemadiff_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/dbschema/sqlite"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func indexRoundTripSchema(c *qt.C, runtime *engine.Runtime, dialect, text string) schemamodel.Database {
	c.Helper()
	options := sqlschema.Options{Owners: runtime.SQL(), Vocabulary: runtime.CoverageVocabulary()}
	schema, _, err := sqlschema.ReadWith(c.Context(), []byte(text), dialect, nil, options)
	c.Assert(err, qt.IsNil)
	return schema
}

func TestCompare_IndexPredicatesFollowTargetStorage(t *testing.T) {
	for _, row := range []struct {
		dialect, ddl string
		stores       bool
		columnUnique bool
	}{
		{dialect: platform.MySQL, ddl: "CREATE TABLE t (tenant INT NOT NULL); CREATE UNIQUE INDEX ix ON t (tenant)", columnUnique: true},
		{dialect: platform.MariaDB, ddl: "CREATE TABLE t (tenant INT NOT NULL); CREATE UNIQUE INDEX ix ON t (tenant)", columnUnique: true},
		{dialect: platform.ClickHouse, ddl: "CREATE TABLE t (tenant Int32, INDEX ix tenant TYPE minmax) ENGINE = MergeTree ORDER BY tenant"},
		{dialect: platform.Postgres, ddl: "CREATE TABLE t (tenant INT NOT NULL); CREATE UNIQUE INDEX ix ON t (tenant)", stores: true},
		{dialect: platform.SQLite, ddl: "CREATE TABLE t (tenant INT NOT NULL); CREATE UNIQUE INDEX ix ON t (tenant)", stores: true},
		{dialect: platform.SQLServer, ddl: "CREATE TABLE t (tenant INT NOT NULL); CREATE UNIQUE INDEX ix ON t (tenant)", stores: true},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			desired := indexRoundTripSchema(c, runtime, row.dialect, row.ddl)
			held := must.Must(goschematodb.ToDBSchema(t.Context(), &desired, row.dialect, runtime))
			held.Tables[0].Columns[0].IsUnique = row.columnUnique
			desired.Indexes[0].Condition = "tenant > 1"
			diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, held, row.dialect, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, row.stores)
		})
	}
}

func TestCompareSchemas_OracleIndexDefinitionChanges(t *testing.T) {
	const table = "CREATE TABLE t (id NUMBER(19) PRIMARY KEY, a NUMBER(10), b VARCHAR2(20)); "
	for _, changed := range []string{
		"CREATE UNIQUE INDEX ix ON t (a)", "CREATE INDEX ix ON t (b)",
		"CREATE INDEX ix ON t (a, b)", "CREATE INDEX ix ON t (a DESC)",
		"CREATE INDEX ix ON t (upper(b) DESC, id)",
	} {
		t.Run(changed, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			before := indexRoundTripSchema(c, runtime, platform.Oracle, table+"CREATE INDEX ix ON t (a)")
			after := indexRoundTripSchema(c, runtime, platform.Oracle, table+changed)
			diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, platform.Oracle, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.IndexesAdded, qt.HasLen, 1)
			c.Assert(diff.IndexesRemoved, qt.HasLen, 1)
			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.Oracle)
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.HasLen, 2)
			c.Assert(statements[0], qt.Contains, "DROP INDEX")
			c.Assert(statements[1], qt.Equals, changed)
		})
	}
}

func TestCompare_OracleIndexCatalogSpelling(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired := indexRoundTripSchema(c, runtime, platform.Oracle,
		`CREATE TABLE t (id NUMBER(19) PRIMARY KEY, b VARCHAR2(20) COLLATE BINARY_CI);
		 CREATE INDEX ix ON t (upper(b) DESC, b);`)
	held := must.Must(goschematodb.ToDBSchema(t.Context(), &desired, platform.Oracle, runtime))
	held.Indexes[0].Parts = []catalog.IndexPart{{Expr: `UPPER("B")`, Desc: true}, {Name: "B"}}
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, held, platform.Oracle, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}

func TestCompare_OracleIndexKeepsAQuotedExpressionIdentifierDistinct(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const table = `CREATE TABLE t (id NUMBER(19) PRIMARY KEY, "1" NUMBER(10)); `
	before := indexRoundTripSchema(c, runtime, platform.Oracle, table+`CREATE INDEX ix ON t ((id + "1"))`)
	after := indexRoundTripSchema(c, runtime, platform.Oracle, table+`CREATE INDEX ix ON t ((id + 1))`)
	diff, err := schemadiff.CompareSchemas(t.Context(), &after, &before, platform.Oracle, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.IndexesAdded, qt.HasLen, 1)
	c.Assert(diff.IndexesRemoved, qt.HasLen, 1)
}

func TestCompare_SqliteMixedIndexPartsConverge(t *testing.T) {
	const ddl = `CREATE TABLE t (a TEXT, b INTEGER, c INTEGER);
CREATE INDEX i ON t (lower(a), b DESC, (b + c) DESC, lower(a) DESC);`
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	db, err := sql.Open("sqlite", ":memory:")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(t.Context(), ddl)
	c.Assert(err, qt.IsNil)
	held, err := sqlite.NewSQLiteReader(db, "").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	desired := indexRoundTripSchema(c, runtime, platform.SQLite, ddl)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, held, platform.SQLite, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}

func TestCompare_MySQLFamilyPrimaryKeyPartsRoundTrip(t *testing.T) {
	const table = "CREATE TABLE t (a VARCHAR(100) NOT NULL, b INT NOT NULL, PRIMARY KEY "
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			desired := indexRoundTripSchema(c, runtime, dialect, table+"(a(20), b DESC))")
			held := must.Must(goschematodb.ToDBSchema(t.Context(), &desired, dialect, runtime))
			exported := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), held, dialect, runtime))
			c.Assert(exported.Tables[0].PrimaryKeyParts, qt.DeepEquals, desired.Tables[0].PrimaryKeyParts)
			diff, err := schemadiff.CompareWithDialect(t.Context(), exported, held, dialect, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse)
			for _, key := range []string{"(a, b DESC)", "(a(20), b)", "(a(21), b DESC)"} {
				changed := indexRoundTripSchema(c, runtime, dialect, table+key+")")
				_, err := schemadiff.CompareWithDialect(t.Context(), &changed, held, dialect, runtime)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err.Error(), qt.Contains, `primary key of "t"`)
			}
		})
	}
}
