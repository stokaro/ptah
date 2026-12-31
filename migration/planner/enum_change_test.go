package planner_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/pgtypename"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// enumPlan compares a declaration with a database, asks for the declared order of
// the values too, and returns the statements of the plan, without its comments.
func enumPlan(c *qt.C, desired *schemamodel.Database, current *catalog.Database) ([]string, error) {
	c.Helper()
	options := config.DefaultCompareOptions()
	options.RebuildReorderedEnums = true
	planned, err := comparedPlan(c, desired, current, options)
	var statements []string
	for _, statement := range planned {
		lines := slices.DeleteFunc(strings.Split(statement, "\n"), func(line string) bool { return line == "" || strings.HasPrefix(line, "--") })
		statements = append(statements, strings.TrimSuffix(strings.Join(lines, "\n"), ";")+";")
	}
	return slices.DeleteFunc(statements, func(statement string) bool { return statement == ";" }), err
}

// comparedPlan is the statements of the plan for what a comparison under options
// finds.
func comparedPlan(c *qt.C, desired *schemamodel.Database, current *catalog.Database, options *config.CompareOptions) ([]string, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	options.Dialect = platform.Postgres
	diff, err := schemadiff.CompareWithOptions(c.Context(), desired, current, options, runtime)
	c.Assert(err, qt.IsNil)
	return planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, platform.Postgres)
}

// guardLevel is the statement ahead of a plan that takes the value c out of the
// enum: it fails with the text it builds where a row holds the value.
func guardLevel(enum string, holders ...string) string {
	return "SELECT ('refusing to take ''c'' out of enum " + enum + " while rows hold it: ' || string_agg(holder, ', ' ORDER BY holder))::integer\nFROM (\n    " +
		strings.Join(holders, "\n    UNION ALL\n    ") + "\n) holders\nHAVING count(*) > 0;"
}

// guardColumn looks for the value in a column of a table.
func guardColumn(table, column string) string {
	return `SELECT 'column ` + column + ` of table ` + table + ` (rows: ' || count(*)::text || ')' AS holder FROM "` + strings.ReplaceAll(table, ".", `"."`) + `"` +
		` WHERE "` + column + `"::text IN ('c') HAVING count(*) > 0`
}

// heldLevel is a table of a database whose column has the enum level, beside
// more columns.
func heldLevel(name string, more ...catalog.Column) catalog.Table {
	return catalog.Table{Name: name, Type: "TABLE", Columns: append([]catalog.Column{
		{Name: "id", DataType: "integer", IsNullable: "YES", OrdinalPosition: 1},
		{Name: "l", DataType: "USER-DEFINED", UDTName: "level", IsNullable: "YES", OrdinalPosition: 2},
	}, more...)}
}

// declaredLevel is a declaration of the table t as [heldLevel] reads it.
func declaredLevel(values []string, more ...schemamodel.Field) *schemamodel.Database {
	return &schemamodel.Database{
		Enums:  []schemamodel.Enum{{Name: "level", Values: values}},
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: append([]schemamodel.Field{
			{StructName: "T", Name: "id", Type: "INTEGER", Nullable: true},
			{StructName: "T", Name: "l", Type: "level", Nullable: true},
		}, more...),
	}
}

// levelIndex is a unique partial index over the enum level, as the catalog holds
// it on a partitioned table, on a partition, or as a copy.
func levelIndex(table, name, comment, parent string) catalog.Index {
	return catalog.Index{Name: name, TableName: table, Columns: []string{"id"}, IsUnique: true, Method: "btree", Condition: "(l = 'a'::level)", Comment: comment, PartitionAttached: parent != "", ParentIndex: parent,
		Definition: "CREATE UNIQUE INDEX " + pgtypename.Spell("", name) + " ON ONLY public." + table + " USING btree (id) WHERE (l = 'a'::level)"}
}

const (
	renameLevel  = `ALTER TYPE "level" RENAME TO "level__ptah_old";`
	createLevel  = `CREATE TYPE "level" AS ENUM ('a', 'b');`
	convertLevel = `ALTER TABLE "t" ALTER COLUMN "l" TYPE level USING "l"::text::level;`
	dropLevel    = `DROP TYPE "level__ptah_old";`
)

// TestGenerateSchemaDiffSQL_PlacesAnAddedEnumValue_HappyPath pins where each new
// value goes. A value whose place is not at the end names a value the type holds
// by then, so two values that are new and next to each other keep their order.
func TestGenerateSchemaDiffSQL_PlacesAnAddedEnumValue_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		held, declared []string
		want           []string
	}{
		{name: "at the end", held: []string{"a"}, declared: []string{"a", "b", "c"},
			want: []string{`ALTER TYPE "level" ADD VALUE 'b';`, `ALTER TYPE "level" ADD VALUE 'c';`}},
		{name: "ahead of the first and between two", held: []string{"info", "error"}, declared: []string{"debug", "info", "warning", "error"},
			want: []string{`ALTER TYPE "level" ADD VALUE 'debug' BEFORE 'info';`, `ALTER TYPE "level" ADD VALUE 'warning' AFTER 'info';`}},
		{name: "several ahead of the first", held: []string{"z"}, declared: []string{"a", "b", "z"},
			want: []string{`ALTER TYPE "level" ADD VALUE 'a' BEFORE 'z';`, `ALTER TYPE "level" ADD VALUE 'b' AFTER 'a';`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: test.held}}}

			got, err := enumPlan(c, declaredLevel(test.declared), current)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQL_LeavesTheOrderOfAnEnum_HappyPath pins the plan nobody
// asked to change the order. The type stays and a comment names both orders, also
// where a domain would refuse the type created again. A value the type gains goes
// behind the value declared ahead of it, and one declared last goes to the end.
func TestGenerateSchemaDiffSQL_LeavesTheOrderOfAnEnum_HappyPath(t *testing.T) {
	const kept = "-- NOT PLANNED: enum level has its values in the order "
	tests := []struct {
		name     string
		declared []string
		// want follows the comment.
		want string
	}{
		{name: "the order alone", declared: []string{"a", "b", "c"}},
		{name: "a value after the first", declared: []string{"a", "n", "b", "c"}, want: "\n" + `ALTER TYPE "level" ADD VALUE 'n' AFTER 'a'`},
		{name: "a value ahead of the first", declared: []string{"n", "a", "b", "c"}, want: "\n" + `ALTER TYPE "level" ADD VALUE 'n' BEFORE 'a'`},
		{name: "a value behind the last", declared: []string{"a", "b", "c", "n"}, want: "\n" + `ALTER TYPE "level" ADD VALUE 'n'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "c", "b"}}},
				FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.ObservedDomain{BaseType: "level"}}))}
			desired := declaredLevel(test.declared)
			desired.FeatureObjects = must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.DesiredDomain{BaseType: "level"}}))

			options := config.DefaultCompareOptions()
			options.ReorderRequest = "ASK=1"
			got, err := comparedPlan(c, desired, current, options)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0], qt.Contains, kept+"('a', 'c', 'b'), and the schema declares ('"+strings.Join(test.declared, "', '")+"')")
			_, statement, _ := strings.Cut(got[0], "to plan it")
			c.Assert(statement, qt.Equals, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQL_RebuildsAnEnumAroundWhatUsesIt_HappyPath pins the
// whole plan of an enum that is created again. The columns converted are the ones
// the database holds of the old type and the plan does not take off it another
// way, and what compares such a column is out of the way while it is converted.
func TestGenerateSchemaDiffSQL_RebuildsAnEnumAroundWhatUsesIt_HappyPath(t *testing.T) {
	notC, notB := "(l <> 'c'::level)", "(l <> 'b'::level)"
	level := func(name string) schemamodel.Field {
		return schemamodel.Field{StructName: "T", Name: name, Type: "level", Nullable: true}
	}
	held := func(name, udt string) catalog.Column {
		return catalog.Column{Name: name, DataType: "USER-DEFINED", UDTName: udt, IsNullable: "YES", OrdinalPosition: 3}
	}
	partition := heldLevel("t1")
	partition.Facets = must.Must(schemaext.NewFacets(&pgtable.ObservedPartitionMember{Parent: "t", Bound: "FOR VALUES IN (1)"}))
	partitioned := declaredLevel([]string{"a", "b"})
	partitioned.Tables = append(partitioned.Tables, schemamodel.Table{StructName: "T1", Name: "t1", Facets: must.Must(schemaext.NewFacets(
		&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{Parent: "t", Bound: "FOR VALUES IN (1)"}}))})
	deeper := heldLevel("t1a")
	deeper.Facets = must.Must(schemaext.NewFacets(&pgtable.ObservedPartitionMember{Parent: "t1", Bound: "FOR VALUES IN (1)"}))
	indexed := declaredLevel([]string{"a", "b"})
	indexed.Tables = append(slices.Clone(partitioned.Tables), schemamodel.Table{StructName: "T1a", Name: "t1a", Facets: must.Must(schemaext.NewFacets(
		&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{Parent: "t1", Bound: "FOR VALUES IN (1)"}}))})
	indexed.Indexes = []schemamodel.Index{
		{StructName: "T", Name: "l_open", Fields: []string{"id"}, Unique: true, Condition: "(l = 'a'::level)"}, {StructName: "T1", Name: "t1_alone", Fields: []string{"id"}},
	}
	tests := []struct {
		name    string
		desired *schemamodel.Database
		current *catalog.Database
		want    []string
	}{
		{name: "another order", desired: declaredLevel([]string{"a", "b"}),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"b", "a"}}}},
			want:    []string{renameLevel, createLevel, convertLevel, dropLevel}},
		{name: "a column the plan adds has the new type", desired: declaredLevel([]string{"a", "b"}, level("n")),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")}},
			want:    []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" ADD COLUMN "n" level;`, convertLevel, dropLevel}},
		{name: "a column the plan drops is dropped before the old type", desired: declaredLevel([]string{"a", "b"}),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t", held("gone", "level"))}},
			want:    []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, convertLevel, `ALTER TABLE "t" DROP COLUMN "gone" CASCADE;`, dropLevel}},
		{name: "a column the plan retypes is converted once", desired: declaredLevel([]string{"a", "b"},
			schemamodel.Field{StructName: "T", Name: "r", Type: "TEXT", Nullable: true}),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t", held("r", "level"))}},
			want:    []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, convertLevel, `ALTER TABLE "t" ALTER COLUMN "r" TYPE TEXT;`, dropLevel}},
		{name: "a table the plan drops is not converted", desired: declaredLevel([]string{"a", "b"}),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("gone"), heldLevel("t")}},
			want:    []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, convertLevel, `DROP TABLE IF EXISTS "gone" CASCADE;`, dropLevel}},
		{name: "a check that stays leaves and comes back", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notB}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level));`, dropLevel}},
		{name: "a check comes back with the clauses the server writes", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB, NotValid: true}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notB, NotValid: true, Definition: "CHECK (" + notB + ") NO INHERIT NOT VALID"}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level)) NO INHERIT NOT VALID;`, dropLevel}},
		{name: "a check that is not valid, from a reader that writes no definition", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB, NotValid: true}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notB, NotValid: true}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level)) NOT VALID;`, dropLevel}},
		{name: "a check that is not enforced, as the server writes it", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB, NotEnforced: true}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notB, NotEnforced: true, Definition: "CHECK (" + notB + ") NOT ENFORCED"}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level)) NOT ENFORCED;`, dropLevel}},
		{name: "a check that is not enforced, from a reader that writes no definition", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB, NotEnforced: true}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notB, NotEnforced: true}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level)) NOT ENFORCED;`, dropLevel}},
		{name: "a check that changes comes back as declared", desired: &schemamodel.Database{
			Enums: declaredLevel([]string{"a", "b"}).Enums, Tables: declaredLevel(nil).Tables, Fields: declaredLevel(nil).Fields,
			Constraints: []schemamodel.Constraint{{StructName: "T", Name: "ck", Type: "CHECK", Table: "t", CheckExpression: notB}},
		}, current: &catalog.Database{Tables: []catalog.Table{heldLevel("t")},
			Constraints: []catalog.Constraint{{Name: "ck", TableName: "t", Type: "CHECK", CheckClause: &notC}}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `ALTER TABLE "t" DROP CONSTRAINT IF EXISTS "ck";`, convertLevel,
				`ALTER TABLE "t" ADD CONSTRAINT "ck" CHECK ((l <> 'b'::level));`, dropLevel}},
		{name: "an array and a value in the default", desired: declaredLevel([]string{"a", "b"},
			schemamodel.Field{StructName: "T", Name: "many", Type: "level[]", Nullable: true, DefaultExpr: "'{a}'"}),
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t", catalog.Column{Name: "many", DataType: "ARRAY", UDTName: "_level", ColumnType: "level[]",
				IsNullable: "YES", ColumnDefault: new("'{a}'::level[]"), OrdinalPosition: 3})}},
			want: []string{guardLevel("level", guardColumn("t", "l"), strings.Replace(guardColumn("t", "many"), `::text IN ('c')`, `::text[] && ARRAY['c']`, 1)), renameLevel, createLevel, convertLevel, `ALTER TABLE "t" ALTER COLUMN "many" DROP DEFAULT;`,
				`ALTER TABLE "t" ALTER COLUMN "many" TYPE level[] USING "many"::text[]::level[];`, `ALTER TABLE "t" ALTER COLUMN "many" SET DEFAULT '{a}';`, dropLevel}},
		{name: "a partition is converted with its parent", desired: partitioned,
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t"), partition}},
			want:    []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, convertLevel, dropLevel}},
		{name: "an index of a partitioned table comes back with its copies", desired: indexed,
			current: &catalog.Database{Tables: []catalog.Table{heldLevel("t"), partition, deeper}, Indexes: []catalog.Index{
				levelIndex("t", "l_open", "", ""), levelIndex("t1", "own name", "one", "l_open"), levelIndex("t1a", "t1a_id_idx", "", "own name"),
				{Name: "t1_alone", TableName: "t1", Columns: []string{"id"}, Definition: "CREATE INDEX t1_alone ON public.t1 USING btree (id)", Method: "btree"},
			}},
			want: []string{guardLevel("level", guardColumn("t", "l")), renameLevel, createLevel, `DROP INDEX "l_open";`, convertLevel,
				`CREATE UNIQUE INDEX t1a_id_idx ON "t1a" USING btree (id) WHERE (l = 'a'::level);`,
				`CREATE UNIQUE INDEX "own name" ON "t1" USING btree (id) WHERE (l = 'a'::level);`, `COMMENT ON INDEX "own name" IS 'one';`,
				`CREATE UNIQUE INDEX l_open ON "t" USING btree (id) WHERE (l = 'a'::level);`, dropLevel}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.current.Enums = append(test.current.Enums, catalog.Enum{Name: "level", Values: []string{"a", "b", "c"}})[:1]

			got, err := enumPlan(c, test.desired, test.current)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQL_RefusesAnEnumItCannotConvert_FailurePath pins that a
// plan which would leave the old type in use is refused. PostgreSQL has no
// statement that gives a domain or a routine the type created again.
func TestGenerateSchemaDiffSQL_RefusesAnEnumItCannotConvert_FailurePath(t *testing.T) {
	tests := []struct {
		name           string
		held, declared schemaext.Value
		want           string
	}{
		{name: "a domain", held: &pgtype.ObservedDomain{BaseType: "level"}, declared: &pgtype.DesiredDomain{BaseType: "level"},
			want: `(?s).*enum level loses 'c'.*: domain d; .*`},
		{name: "a composite type", held: &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "x", Type: "level"}}},
			declared: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "x", Type: "level"}}},
			want:     `(?s).*enum level loses 'c'.*: composite type d; .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := declaredLevel([]string{"a", "b"})
			desired.FeatureObjects = must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(test.declared.Kind(), "", "d"), Value: test.declared}))
			current := &catalog.Database{
				Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}},
				FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: pgtype.Ref(test.held.Kind(), "", "d"), Value: test.held})),
			}

			got, err := enumPlan(c, desired, current)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// namesakeLevels are the enum x.level, which loses a value, and the enum level of
// the default schema, which a routine, a domain and a composite type name in the
// spelling given.
func namesakeLevels(spelling string) (desired *schemamodel.Database, current *catalog.Database) {
	desired = &schemamodel.Database{
		Schemas:   []schemamodel.Schema{{Name: "x"}},
		Enums:     []schemamodel.Enum{{Schema: "x", Name: "level", Values: []string{"a", "b"}}, {Schema: "public", Name: "level", Values: []string{"q"}}},
		Tables:    []schemamodel.Table{{StructName: "T", Schema: "x", Name: "t"}},
		Fields:    []schemamodel.Field{{StructName: "T", Name: "l", Type: "x.level", Nullable: true}},
		Functions: []schemamodel.Function{{Name: "f", Parameters: "v " + spelling, Returns: "integer", Language: "sql", Body: "SELECT 1"}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.DesiredDomain{BaseType: spelling}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "c"), Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "v", Type: spelling}}}},
		)),
	}
	table := heldLevel("t")
	table.Schema, table.Columns = "x", table.Columns[1:]
	table.Columns[0].UDTSchema = "x"
	current = &catalog.Database{
		Schemas:   []catalog.Schema{{Name: "x"}},
		Enums:     []catalog.Enum{{Schema: "x", Name: "level", Values: []string{"a", "b", "c"}}, {Name: "level", Values: []string{"q"}}},
		Tables:    []catalog.Table{table},
		Functions: []catalog.Function{{Name: "f", Parameters: "v " + spelling, Returns: "integer", Language: "sql", Body: "SELECT 1", Volatility: "VOLATILE", Security: "INVOKER", Kind: "FUNCTION"}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.ObservedDomain{BaseType: spelling}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "", "c"), Value: &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "v", Type: spelling}}}},
		)),
	}
	return desired, current
}

// TestGenerateSchemaDiffSQL_RebuildsAnEnumBesideItsNamesake_HappyPath pins that
// a use of another schema's enum of the same name stops no rebuild.
func TestGenerateSchemaDiffSQL_RebuildsAnEnumBesideItsNamesake_HappyPath(t *testing.T) {
	for _, spelling := range []string{"level", "public.level", "level[]"} {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			desired, current := namesakeLevels(spelling)

			got, err := enumPlan(c, desired, current)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, []string{
				guardLevel("x.level", guardColumn("x.t", "l")), `ALTER TYPE "x"."level" RENAME TO "level__ptah_old";`, `CREATE TYPE "x"."level" AS ENUM ('a', 'b');`,
				`ALTER TABLE "x"."t" ALTER COLUMN "l" TYPE x.level USING "l"::text::x.level;`, `DROP TYPE "x"."level__ptah_old";`,
			})
		})
	}
}

// TestGenerateSchemaDiffSQL_RefusesAnEnumNamedWithItsSchema_FailurePath is the
// control of the test above: each of the three names the enum that is created
// again.
func TestGenerateSchemaDiffSQL_RefusesAnEnumNamedWithItsSchema_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired, current := namesakeLevels("x.level")

	got, err := enumPlan(c, desired, current)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*enum x\.level loses 'c'.*: composite type c, domain d, function f; .*`)
	c.Assert(got, qt.HasLen, 0)
}

// TestGenerateSchemaDiffSQL_RefusesAnEnumARoutineOrAKeyUses_FailurePath pins the
// refusal for a routine whose signature names the enum and for a foreign key,
// whose two columns would have different types while the first is converted.
func TestGenerateSchemaDiffSQL_RefusesAnEnumARoutineOrAKeyUses_FailurePath(t *testing.T) {
	desired := declaredLevel([]string{"a", "b"})
	desired.Functions = []schemamodel.Function{{Name: "f", Parameters: "x level[]", Returns: "integer", Language: "sql", Body: "SELECT 1"}}
	keyed := declaredLevel([]string{"a", "b"})
	keyed.Constraints = []schemamodel.Constraint{{StructName: "T", Name: "t_l_fkey", Type: "FOREIGN KEY", Table: "t", Columns: []string{"l"}, ForeignTable: "p", ForeignColumn: "l"}}
	tests := []struct {
		name    string
		desired *schemamodel.Database
		current *catalog.Database
		want    string
	}{
		{name: "a routine", desired: desired, want: `(?s).*: function f; .*`, current: &catalog.Database{
			Functions: []catalog.Function{{Name: "f", Parameters: "x level[]", Returns: "integer", Language: "sql", Body: "SELECT 1", Volatility: "VOLATILE", Security: "INVOKER", Kind: "FUNCTION"}},
		}},
		{name: "a foreign key", desired: keyed, want: `(?s).*foreign key t_l_fkey of table t.*`, current: &catalog.Database{
			Constraints: []catalog.Constraint{{Name: "t_l_fkey", TableName: "t", Type: "FOREIGN KEY", ColumnName: "l", ColumnNames: []string{"l"},
				ForeignTable: new("p"), ForeignColumn: new("l"), ForeignColumns: []string{"l"}}},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.current.Tables = []catalog.Table{heldLevel("t")}
			test.current.Enums = []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}}

			got, err := enumPlan(c, test.desired, test.current)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// TestGenerateSchemaDiffSQL_KeepsTheOldEnumsNameWithinTheLimit pins the name the
// old type has while its columns are converted. The server cuts a name at 63
// bytes, and a cut suffix would give the old type the name of the new one. The
// checksum of the whole name keeps two enums apart that differ behind the cut.
func TestGenerateSchemaDiffSQL_KeepsTheOldEnumsNameWithinTheLimit(t *testing.T) {
	c := qt.New(t)
	name := strings.Repeat("é", 31) + "z"
	desired := declaredLevel([]string{"a"})
	desired.Enums[0].Name, desired.Fields[1].Type = name, `"`+name+`"`
	table := heldLevel("t")
	table.Columns[1].UDTName = name
	current := &catalog.Database{Tables: []catalog.Table{table}, Enums: []catalog.Enum{{Name: name, Values: []string{"a", "b"}}}}

	got, err := enumPlan(c, desired, current)

	c.Assert(err, qt.IsNil)
	c.Assert(got[1], qt.Equals, `ALTER TYPE "`+name+`" RENAME TO "`+strings.Repeat("é", 22)+`_53f301c1__ptah_old";`)
	c.Assert(got[len(got)-1], qt.Equals, `DROP TYPE "`+strings.Repeat("é", 22)+`_53f301c1__ptah_old";`)
}

// TestGenerateSchemaDiffSQL_RebuildsAnEnumADroppedDomainUses_HappyPath is the
// control on the refusal: a domain the plan drops stops using the old type.
func TestGenerateSchemaDiffSQL_RebuildsAnEnumADroppedDomainUses_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.ObservedDomain{BaseType: "level"},
		})),
	}

	desired := declaredLevel([]string{"a", "b"})
	definitions := must.Must(builtin.New()).Codecs().Definitions()
	domains := definitions[slices.IndexFunc(definitions, func(model schemaext.CodecIdentity) bool {
		return model.Kind == pgtype.DomainKind && model.Representation == schemaext.Desired
	})]
	desired.FeatureCoverage = must.Must(schemaext.NewCoverage(schemaext.Desired, []schemaext.KindCoverage{{
		Model: domains, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete}),
	}}, nil))

	got, err := enumPlan(c, desired, current)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Contains, renameLevel)
	c.Assert(got[len(got)-1], qt.Equals, dropLevel)
}

// TestGenerateSchemaDiffAST_AColumnOfATypeCreatedAgain pins that the operation
// says the column keeps its type, however the server and the schema spell it. The
// rating of a plan reads the statement that writes the table again from that.
func TestGenerateSchemaDiffAST_AColumnOfATypeCreatedAgain(t *testing.T) {
	tests := []struct {
		name   string
		column catalog.Column
		field  string
	}{
		{name: "the type", column: catalog.Column{DataType: "USER-DEFINED", UDTName: "level"}, field: "level"},
		{name: "an array", column: catalog.Column{DataType: "ARRAY", UDTName: "_level", ColumnType: "level[]"}, field: "public.level[]"},
		{name: "an array of two dimensions", column: catalog.Column{DataType: "ARRAY", UDTName: "_level", ColumnType: "level[]"}, field: "public.level[][]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			test.column.Name, test.column.IsNullable, test.column.OrdinalPosition = "l", "YES", 1
			current := &catalog.Database{Tables: []catalog.Table{{Name: "t", Type: "TABLE", Columns: []catalog.Column{test.column}}},
				Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}}}
			desired := declaredLevel([]string{"a", "b"})
			desired.Fields = []schemamodel.Field{{StructName: "T", Name: "l", Type: test.field, Nullable: true}}
			diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, runtime))

			nodes, err := planner.GenerateSchemaDiffAST(c.Context(), runtime, diff, platform.Postgres)

			c.Assert(err, qt.IsNil)
			at := slices.IndexFunc(nodes, func(node ast.Node) bool { _, ok := node.(*ast.AlterTableNode); return ok })
			modify := nodes[at].(*ast.AlterTableNode).Operations[0].(*ast.ModifyColumnOperation)
			c.Assert(modify.Changed, qt.Equals, ast.ColumnProperties{Type: true})
			c.Assert(modify.PreviousType, qt.Equals, modify.Column.Type)
		})
	}
}
