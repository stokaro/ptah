package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/modelast"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// parseOneIndex parses a document holding exactly one CREATE INDEX and converts
// it the way every SQL schema source does.
func parseOneIndex(c *qt.C, sql string) schemamodel.Index {
	c.Helper()
	return parseOneIndexFor(c, sql, "")
}

// parseOneIndexFor is parseOneIndex for a document whose source platform is
// sourcePlatform.
func parseOneIndexFor(c *qt.C, sql, sourcePlatform string) schemamodel.Index {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(platform.Postgres)).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	node, ok := statements.Statements[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	return sqlschema.ToIndex(node, sourcePlatform)
}

// TestToIndex_KeySuffixes pins the index key suffixes the SQL surface has to
// read back out of DDL that Ptah's own PostgreSQL renderer wrote.
//
// Treating a key list element as one opaque string makes every element that is
// not a bare identifier an EXPRESSION -- suffix and all. Measured on live
// PostgreSQL 17.10, that turns `schema diff --from <db> --to file://<the SQL
// inspect just wrote for that db>` into a DROP plus a CREATE that psql refuses
// with `syntax error`, so applying the plan leaves the table with no
// index at all.
func TestToIndex_KeySuffixes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		sql    string
		parts  []schemamodel.IndexPart
		fields []string
	}{
		{
			name:   "a parameterised operator class keeps its key and its parameters",
			sql:    `CREATE INDEX "i" ON "t" USING gist ("tsv" tsvector_ops(siglen=64));`,
			parts:  []schemamodel.IndexPart{{Name: "tsv", Operator: "tsvector_ops(siglen=64)"}},
			fields: []string{"tsv"},
		},
		{
			name:   "operator class parameters are re-spelled the way the catalog reports them",
			sql:    `CREATE INDEX "i" ON "t" USING gist ("tsv" tsvector_ops (siglen = '64'));`,
			parts:  []schemamodel.IndexPart{{Name: "tsv", Operator: "tsvector_ops(siglen=64)"}},
			fields: []string{"tsv"},
		},
		{
			name:   "several operator class parameters keep the catalog's separator",
			sql:    `CREATE INDEX "i" ON "t" USING gist ("tsv" tsvector_ops (siglen = 64, other = 2));`,
			parts:  []schemamodel.IndexPart{{Name: "tsv", Operator: "tsvector_ops(siglen=64, other=2)"}},
			fields: []string{"tsv"},
		},
		{
			name:   "a bare operator class keeps its key",
			sql:    `CREATE INDEX "i" ON "t" ("code" text_pattern_ops);`,
			parts:  []schemamodel.IndexPart{{Name: "code", Operator: "text_pattern_ops"}},
			fields: []string{"code"},
		},
		{
			name:   "DESC and NULLS LAST are read off the key, not into it",
			sql:    `CREATE INDEX "i" ON "t" ("created_at" DESC NULLS LAST);`,
			parts:  []schemamodel.IndexPart{{Name: "created_at", Desc: true, NullsOrder: schemamodel.NullsOrderLast}},
			fields: []string{"created_at"},
		},
		{
			name:   "NULLS FIRST without a direction is read off the key",
			sql:    `CREATE INDEX "i" ON "t" ("score" NULLS FIRST);`,
			parts:  []schemamodel.IndexPart{{Name: "score", NullsOrder: schemamodel.NullsOrderFirst}},
			fields: []string{"score"},
		},
		{
			name:   "ASC is consumed, because the catalog reports an ascending key by saying nothing",
			sql:    `CREATE INDEX "i" ON "t" ("score" ASC);`,
			parts:  []schemamodel.IndexPart{{Name: "score"}},
			fields: []string{"score"},
		},
		{
			name: "every suffix at once, on the key that carries it",
			sql:  `CREATE INDEX "i" ON "t" ("a", "b" text_pattern_ops DESC NULLS FIRST, ("lower"("c")) text_pattern_ops);`,
			parts: []schemamodel.IndexPart{
				{Name: "a"},
				{Name: "b", Operator: "text_pattern_ops", Desc: true, NullsOrder: schemamodel.NullsOrderFirst},
				{Expr: `"lower"("c")`, Operator: "text_pattern_ops"},
			},
			fields: []string{"a", "b", `"lower"("c")`},
		},
		{
			name:   "a plain key list is left on the legacy path",
			sql:    `CREATE INDEX "i" ON "t" ("name");`,
			parts:  nil,
			fields: []string{"name"},
		},
		{
			name:   "a bare expression key list is left on the legacy path",
			sql:    `CREATE INDEX "i" ON "t" ((lower(name)));`,
			parts:  []schemamodel.IndexPart{{Expr: "(lower(name))"}},
			fields: []string{"(lower(name))"},
		},
		{
			name:   "a per-key COLLATE leaves the whole list alone rather than dropping it",
			sql:    `CREATE INDEX "i" ON "t" ("name" COLLATE "C" DESC);`,
			parts:  []schemamodel.IndexPart{{Expr: `"name" COLLATE "C" DESC`}},
			fields: []string{`"name" COLLATE "C" DESC`},
		},
		{
			name:   "a MySQL prefix length is not an operator class",
			sql:    "CREATE INDEX `i` ON `t` (`name`(10) DESC);",
			parts:  []schemamodel.IndexPart{{Expr: "`name`(10) DESC"}},
			fields: []string{"`name`(10) DESC"},
		},
		{
			name:   "a backtick-quoted key grows no operator class",
			sql:    "CREATE INDEX `i` ON `t` (`code` text_pattern_ops);",
			parts:  []schemamodel.IndexPart{{Expr: "`code` text_pattern_ops"}},
			fields: []string{"`code` text_pattern_ops"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			index := parseOneIndex(c, tt.sql)
			c.Assert(index.Parts, qt.DeepEquals, tt.parts)
			c.Assert(index.Fields, qt.DeepEquals, tt.fields)
		})
	}
}

// TestToIndex_CollatedKeyHasOneSpelling reads a SQLite column under a COLLATE
// of its own into the spelling the SQLite reader gives the key, so a document
// and a database compare equal however the document quotes, spaces or comments
// it. PostgreSQL and YugabyteDB keep the column and each clause of the key in a
// place of its own.
func TestToIndex_CollatedKeyHasOneSpelling(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dialect string
		sql     string
		parts   []schemamodel.IndexPart
		fields  []string
	}{
		{
			name:    "SQLite mixed function and directed column",
			dialect: platform.SQLite,
			sql:     `CREATE INDEX i ON t (lower(email), created_at DESC, lower(name) DESC);`,
			parts: []schemamodel.IndexPart{
				{Expr: "lower(email)"}, {Name: "created_at", Desc: true}, {Expr: "lower(name)", Desc: true},
			},
			fields: []string{"lower(email)", "created_at", "lower(name)"},
		},
		{
			name:    "PostgreSQL function and qualified operator class",
			dialect: platform.Postgres,
			sql:     `CREATE INDEX i ON t (lower(email) text_pattern_ops, name public.gin_trgm_ops, name COLLATE "C" text_pattern_ops);`,
			parts: []schemamodel.IndexPart{
				{Expr: "lower(email)", Operator: "text_pattern_ops"},
				{Name: "name", Operator: "public.gin_trgm_ops"},
				{Name: "name", Collation: "C", Operator: "text_pattern_ops"},
			},
			fields: []string{"lower(email)", "name", "name"},
		},
		{
			name:    "a bare key",
			dialect: platform.SQLite,
			sql:     `CREATE INDEX i ON t (code COLLATE NOCASE);`,
			parts:   []schemamodel.IndexPart{{Expr: "code COLLATE NOCASE"}},
			fields:  []string{"code COLLATE NOCASE"},
		},
		{
			name:    "a quoted key with a comment and an ASC",
			dialect: platform.SQLite,
			sql:     `CREATE INDEX i ON t ("code"  COLLATE /*x*/ NOCASE ASC);`,
			parts:   []schemamodel.IndexPart{{Expr: "code COLLATE NOCASE"}},
			fields:  []string{"code COLLATE NOCASE"},
		},
		{
			name:    "a key that descends beside a column",
			dialect: platform.SQLite,
			sql:     `CREATE INDEX i ON t (id, "code" COLLATE NOCASE DESC);`,
			parts:   []schemamodel.IndexPart{{Name: "id"}, {Expr: "code COLLATE NOCASE", Desc: true}},
			fields:  []string{"id", "code COLLATE NOCASE"},
		},
		{
			name:    "a name that needs its quotes",
			dialect: platform.SQLite,
			sql:     `CREATE INDEX i ON t ("my code" COLLATE NOCASE);`,
			parts:   []schemamodel.IndexPart{{Expr: `"my code" COLLATE NOCASE`}},
			fields:  []string{`"my code" COLLATE NOCASE`},
		},
		{
			name:    "a PostgreSQL key is its column and a collation",
			dialect: platform.Postgres,
			sql:     `CREATE INDEX i ON t ("Code" COLLATE "C" DESC, lower(v) COLLATE app."Mixed");`,
			parts: []schemamodel.IndexPart{
				{Name: "Code", Collation: "C", Desc: true}, {Expr: "lower(v)", Collation: `"app"."Mixed"`},
			},
			fields: []string{"Code", "lower(v)"},
		},
		{
			name:    "YugabyteDB keys that say how they split the index",
			dialect: platform.YugabyteDB,
			sql:     `CREATE INDEX i ON t ((a, b) HASH, c ASC, d);`,
			parts: []schemamodel.IndexPart{
				{Name: "a", Sharding: schemamodel.IndexShardingHash}, {Name: "b", Sharding: schemamodel.IndexShardingHash},
				{Name: "c", Sharding: schemamodel.IndexShardingRange}, {Name: "d"},
			},
			fields: []string{"a", "b", "c", "d"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			statements, err := parser.NewParser(tt.sql, parser.WithDialect(tt.dialect)).Parse()
			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			node, ok := statements.Statements[0].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)

			index := sqlschema.ToIndex(node, tt.dialect)

			c.Assert(index.Parts, qt.DeepEquals, tt.parts)
			c.Assert(index.Fields, qt.DeepEquals, tt.fields)
		})
	}
}

func TestToIndex_MySQLFamilyStandaloneIndexKeepsItsPrefixes(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parser.NewParser("CREATE UNIQUE INDEX k ON q (`s` (5) DESC, id ASC);", parser.WithDialect(dialect)).Parse()
			c.Assert(err, qt.IsNil)
			node, ok := statements.Statements[0].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)
			index := sqlschema.ToIndex(node, dialect)
			c.Assert(index.Parts, qt.DeepEquals, []schemamodel.IndexPart{{Name: "s", Prefix: "5", Desc: true}, {Name: "id"}})
		})
	}
}

// TestToIndex_StructuredPartsKeepTheirNullsOrdering guards the other hop into
// the same field.
//
// A source that already hands this converter structured parts -- anything that
// builds an [ast.IndexNode] rather than going through the SQL frontend -- had
// its NULLS ordering dropped here, silently, while the direction it belongs to
// came through. A sort direction and its NULLS ordering are one property in two
// fields, and an index that differs from its own description on a property
// neither side can show is a rebuild the comparator plans forever.
func TestToIndex_StructuredPartsKeepTheirNullsOrdering(t *testing.T) {
	t.Parallel()
	c := qt.New(t)

	node := ast.NewIndex("i", "t").SetParts([]ast.IndexPart{
		{Name: "created_at", Desc: true, NullsOrder: ast.NullsOrderLast},
		{Name: "score", NullsOrder: ast.NullsOrderFirst},
	})

	c.Assert(sqlschema.ToIndex(node, "").Parts, qt.DeepEquals, []schemamodel.IndexPart{
		{Name: "created_at", Desc: true, NullsOrder: schemamodel.NullsOrderLast},
		{Name: "score", NullsOrder: schemamodel.NullsOrderFirst},
	})
}

// TestPostgresIndexDDLSurvivesItsOwnSQLSurface is the property the blocker was
// about, stated directly: what the PostgreSQL renderer writes for an index, the
// SQL surface reads back into a model the renderer writes identically.
//
// A regression here is not cosmetic. The second rendering IS the DDL a plan
// replays when a `.sql` document is the desired state, and the shapes below
// were all measured being planned as `(("tsv" tsvector_ops(siglen=64)))`, which
// PostgreSQL 17.10 refuses at exit 3.
func TestPostgresIndexDDLSurvivesItsOwnSQLSurface(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ddl  string
	}{
		{
			name: "parameterised default operator class",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" USING gist ("tsv" tsvector_ops(siglen=64));`,
		},
		{
			name: "non-default operator class",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" ("code" text_pattern_ops);`,
		},
		{
			name: "descending key with an explicit NULLS ordering",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" ("created_at" DESC NULLS LAST);`,
		},
		{
			name: "ascending key with an explicit NULLS ordering",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" ("score" NULLS FIRST);`,
		},
		{
			name: "plain key",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" ("name");`,
		},
		{
			name: "storage parameters",
			ddl:  `CREATE INDEX IF NOT EXISTS "i" ON "t" USING brin ("ts") WITH (pages_per_range='32');`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			index := parseOneIndex(c, tt.ddl)
			rendered, err := builtin.RenderSQL(platform.Postgres, modelast.FromIndex(index))
			c.Assert(err, qt.IsNil)
			c.Assert(rendered, qt.Equals, tt.ddl+"\n")
		})
	}
}

// A # is the XOR operator on PostgreSQL: the key's expression ends at its
// closing parenthesis and the DESC behind it is the direction, where a # read
// as a comment would leave both in the expression text.
func TestToIndex_HashOperatorKey(t *testing.T) {
	c := qt.New(t)

	index := parseOneIndexFor(c, `CREATE INDEX "i" ON "t" (("a" # "b") DESC);`, platform.Postgres)

	c.Assert(index.Parts, qt.DeepEquals, []schemamodel.IndexPart{{Expr: `"a" # "b"`, Desc: true}})
}
