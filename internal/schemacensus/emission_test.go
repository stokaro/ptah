package schemacensus_test

import (
	"context"
	"sync"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemacensus"
)

// measuredEmissions renders the corpus once for the five tests that read it,
// the way measured and measuredPlan serve the census tests: every one of them
// asks a different question of the same render.
var measuredEmissions = sync.OnceValue(func() schemacensus.CorpusEmissions {
	return must.Must(schemacensus.MeasureEmissions(context.Background(), builtintest.Runtime()))
})

// TestMeasureEmissions_EveryPhysicalObjectIsEmittedOnce is #2606's second
// invariant, measured over the corpus rather than asserted.
//
// A physical object with two DDL emission paths shows up here as one name
// created twice in one render. #2583 was that shape: a self-reference derived
// by internal/deporder while the constraint path already carried it.
func TestMeasureEmissions_EveryPhysicalObjectIsEmittedOnce(t *testing.T) {
	c := qt.New(t)

	measured := measuredEmissions()

	c.Assert(measured.Duplicates, qt.HasLen, 0, qt.Commentf(
		"a physical object was created more than once in one render, so it has two emission paths"))
}

// TestMeasureEmissions_TheCorpusActuallyRenders is the floor the assertion
// above needs.
//
// Zero duplicates is what a corpus that rendered nothing reports, and what an
// extractor that recognized nothing reports. Both would leave the invariant
// unmeasured while the test above stayed green, and neither is distinguishable
// from the invariant holding without a count.
//
// The number is a floor rather than an equality: adding a fixture or a release
// line raises it, and a gate that had to be edited for every such change would
// be edited without being read. It was 3986 when this was written.
func TestMeasureEmissions_TheCorpusActuallyRenders(t *testing.T) {
	c := qt.New(t)

	measured := measuredEmissions()

	c.Assert(measured.Objects > 3000, qt.IsTrue, qt.Commentf(
		"the corpus emitted %d objects, so the duplicate check above measured almost nothing",
		measured.Objects))
}

// TestMeasureEmissions_EveryCellContributes is the floor one level down, and
// the total cannot stand in for it.
//
// A cell whose render errors contributes nothing, deliberately: a refusal
// creates no object, so there is nothing for the invariant to be about. What
// that also does is make a target that stops rendering ENTIRELY
// indistinguishable from one that has nothing to say -- the duplicate check
// reports zero because nothing was measured, and the total reports success
// because the others carried it.
//
// Measured on the corpus this was written against: 3986 objects over 31 cells,
// of which the largest is 181. Five could go dark and the total would still be
// above any floor worth writing. A renderer refusal introduced for one release
// line is an ordinary change -- #2586 was exactly that for one dialect.
//
// Per cell rather than per dialect, because a dialect is dark exactly when all
// of its cells are: a dialect check would report nothing this does not, and
// could not be made to fail on its own.
func TestMeasureEmissions_EveryCellContributes(t *testing.T) {
	c := qt.New(t)

	measured := measuredEmissions()

	c.Assert(measured.DarkCells, qt.HasLen, 0, qt.Commentf(
		"these declared cells rendered no object at all, so nothing about them was measured"))
}

// TestMeasureEmissions_EveryFixtureContributes is the same floor on the other
// axis, and neither can be derived from the other.
//
// A fixture that renders nowhere still leaves every cell contributing, because
// the other fixtures do -- so the cell floor above passes over it. Measured:
// 97 fixtures, the largest contributing 93 of 3986, so any ten could stop
// contributing with every other assertion here green.
//
// Dark here means neither rendered nor refused, which is weaker than the cell
// rule on purpose. A fixture every target refuses is deliberate --
// `column-unique-expr` is refused on all 31 cells, because uniqueness over an
// expression is not implemented -- and a refusal is a measurement in this
// package rather than an absence of one. Requiring an OBJECT from every
// fixture would have made that fixture a permanent failure, which is how a
// gate gets an exemption list and then a stale one.
func TestMeasureEmissions_EveryFixtureContributes(t *testing.T) {
	c := qt.New(t)

	measured := measuredEmissions()

	c.Assert(measured.DarkFixtures, qt.HasLen, 0, qt.Commentf(
		"these fixtures rendered no object on any declared cell"))
}

// TestMeasureEmissions_TheGuardsBlindSpotsAreWrittenDown is the half that keeps
// the guard from reporting over statements it cannot read.
//
// A statement shape the extractor does not classify contributes no object, so
// a duplicate inside it is invisible. Every such shape is listed here, and each
// one is either a statement that creates nothing or a fragment of one that
// does. A shape leaving this list is fine; a NEW one appearing means the
// renderers grew a statement nobody has decided about, and that decision
// belongs in review rather than in silence.
func TestMeasureEmissions_TheGuardsBlindSpotsAreWrittenDown(t *testing.T) {
	c := qt.New(t)

	measured := measuredEmissions()

	c.Assert(measured.Unclassified, qt.DeepEquals, []string{
		// A PL/pgSQL or SQL function body carries its own semicolons, so the
		// split leaves these two tails behind. The CREATE FUNCTION that owns
		// them is the first fragment and is classified.
		"$$ LANGUAGE PLPGSQL",
		"$$ LANGUAGE SQL",
		// The tail of SQL Server's comment on a table written without a
		// schema: an sp_executesql batch whose literal carries the
		// declaration and the call, each ending in a semicolon. The head is
		// listed below, and the call between them is the comment's own
		// shape. The batch creates no object.
		"'",
		// The tail of SQL Server's security policy on a table written without
		// a schema, the same batch with the statement it builds: the CONCAT
		// that ends the statement's literal, the declaration of the variable it
		// builds the statement in, and the EXEC that runs it. The policy it
		// creates is invisible to the duplicate check; the collector keys
		// policies by name, so a document declares each once.
		"'')",
		// A rule about objects nobody has created yet. It creates none itself,
		// so the guard has no name to count.
		"ALTER DEFAULT PRIVILEGES",
		// Alterations of an object something else created: a materialized
		// view, a publication and a view given to their owners, an event
		// trigger enabled after creation, a role, a
		// sequence, a table. The two SQL Server tables are a CHECK and a
		// foreign key disabled with NOCHECK CONSTRAINT once created.
		"ALTER EVENT TRIGGER",
		"ALTER MATERIALIZED VIEW",
		"ALTER PUBLICATION \"FEED\"",
		"ALTER ROLE \"APP_READER\"",
		"ALTER SEQUENCE \"PUBLIC\".\"ORDER_SEQ\"",
		"ALTER TABLE \"T\"",
		"ALTER TABLE [CHILDREN]",
		"ALTER TABLE [PARENTS]",
		"ALTER TABLE `B`",
		"ALTER TABLE `T`",
		"ALTER VIEW \"OWNED\"",
		// Documentation and privileges, which create no object.
		"COMMENT ON AGGREGATE",
		"COMMENT ON COLUMN",
		"COMMENT ON CONSTRAINT",
		"COMMENT ON DOMAIN",
		"COMMENT ON EXTENSION",
		"COMMENT ON FUNCTION",
		"COMMENT ON INDEX",
		"COMMENT ON MATERIALIZED",
		"COMMENT ON POLICY",
		"COMMENT ON ROLE",
		"COMMENT ON SCHEMA",
		"COMMENT ON SEQUENCE",
		"COMMENT ON TABLE",
		"COMMENT ON TRIGGER",
		"COMMENT ON TYPE",
		"COMMENT ON VIEW",
		"DECLARE @PTAH_STATEMENT NVARCHAR(MAX)",
		// A privilege denied, which creates no object.
		"DENY SELECT ON",
		// The third tail of a split function body.
		"END",
		// SQL Server's spelling of a comment.
		"EXEC SP_ADDEXTENDEDPROPERTY @NAME",
		"EXEC SP_EXECUTESQL @PTAH_STATEMENT",
		// The head of the batch that sets a comment on a table written without
		// a schema, or creates a security policy on one, which declares the
		// schema it reads when it runs.
		"EXEC SP_EXECUTESQL N'DECLARE",
		// A role granted to a role, which creates no object.
		"GRANT \"READERS\" TO",
		"GRANT EXECUTE ON",
		"GRANT SELECT ON",
		"GRANT UPDATE (\"LABEL\")",
		"GRANT USAGE ON",
		// SQL Server's spelling of a comment on a schema it may find holding one.
		"IF NOT EXISTS",
		// A privilege or its grant option taken away creates no object either.
		"REVOKE GRANT OPTION",
		"REVOKE INSERT ON",
		// TimescaleDB converts a table that CREATE TABLE already made.
		"SELECT CREATE_HYPERTABLE('\"T\"', BY_RANGE('AT'),",
		"SELECT CREATE_HYPERTABLE('\"T\"', BY_RANGE('AT',",
		// The session's sql_mode, saved and set around a MySQL-family routine
		// or trigger that carries its own, which creates no object.
		"SET @PTAH_SQL_MODE =",
		"SET SESSION SQL_MODE",
	})
}

// TestEmissionsOf_ReadsTheShapesTheRenderersWrite pins the classification, one
// shape per row.
//
// The rows that matter are the ones a leading-clause reader gets wrong: a
// constraint written inside a CREATE TABLE body is the same physical object an
// ALTER TABLE ... ADD CONSTRAINT creates, and SQL Server puts both an index and
// a schema behind a conditional that begins the statement.
func TestEmissionsOf_ReadsTheShapesTheRenderersWrite(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
		want       []schemacensus.Emission
	}{
		{
			name:       "a table",
			statements: []string{`CREATE TABLE "nodes" ("id" BIGINT);`},
			want:       []schemacensus.Emission{{Kind: "table", Name: "nodes"}},
		},
		{
			name:       "a PostgreSQL cast",
			statements: []string{"CREATE CAST (text AS character varying) WITH INOUT AS ASSIGNMENT;"},
			want:       []schemacensus.Emission{{Kind: "cast", Name: "text as character varying"}},
		},
		{
			name:       "SQL Server full-text catalog and index",
			statements: []string{"CREATE FULLTEXT CATALOG [search];", "CREATE FULLTEXT INDEX ON [app].[items] ([title]) KEY INDEX [pk_items] ON [search];"},
			want:       []schemacensus.Emission{{Kind: "fulltext catalog", Name: "search"}, {Kind: "fulltext index", Name: "app.items"}},
		},
		{
			name:       "a ClickHouse dictionary",
			statements: []string{"CREATE DICTIONARY app.names (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(HASHED()) LIFETIME(300);"},
			want:       []schemacensus.Emission{{Kind: "dictionary", Name: "app.names"}},
		},
		{
			name:       "a ClickHouse row policy",
			statements: []string{"CREATE ROW POLICY `tenant_rows` ON `t` USING (tenant = 1) AS RESTRICTIVE TO `reader`;"},
			want:       []schemacensus.Emission{{Kind: "row policy", Name: "tenant_rows"}},
		},
		{
			name:       "a ClickHouse resource",
			statements: []string{"CREATE RESOURCE `disk_read` (READ DISK `s3`);"},
			want:       []schemacensus.Emission{{Kind: "resource", Name: "disk_read"}},
		},
		{
			name:       "a ClickHouse workload",
			statements: []string{"CREATE WORKLOAD `production` IN `all` SETTINGS weight = 9 FOR `disk_read`;"},
			want:       []schemacensus.Emission{{Kind: "workload", Name: "production"}},
		},
		{
			name:       "a table and the constraint inside it",
			statements: []string{"CREATE TABLE `t` (`s` VARCHAR(32), CONSTRAINT `t_s_uq` UNIQUE (`s`));"},
			want: []schemacensus.Emission{
				{Kind: "table", Name: "t"},
				{Kind: "constraint", Name: "t.t_s_uq"},
			},
		},
		{
			name:       "a constraint added afterwards",
			statements: []string{`ALTER TABLE "nodes" ADD CONSTRAINT "fk_nodes_parent" FOREIGN KEY ("parent_id") REFERENCES "nodes"("id");`},
			want:       []schemacensus.Emission{{Kind: "constraint", Name: "nodes.fk_nodes_parent"}},
		},
		{
			name:       "an index behind SQL Server's existence check",
			statements: []string{"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'idx_t_s' AND object_id = OBJECT_ID('t'))\nCREATE UNIQUE INDEX [idx_t_s] ON [t] ([s]);"},
			want:       []schemacensus.Emission{{Kind: "index", Name: "idx_t_s"}},
		},
		{
			name:       "a schema inside SQL Server's EXEC",
			statements: []string{"IF SCHEMA_ID('app') IS NULL\n    EXEC('CREATE SCHEMA [app]');"},
			want:       []schemacensus.Emission{{Kind: "schema", Name: "app"}},
		},
		{
			name:       "a comment header in front of the statement",
			statements: []string{"-- create \"nodes\" table\nCREATE TABLE \"nodes\" (\n  \"id\" BIGINT\n);\n\n"},
			want:       []schemacensus.Emission{{Kind: "table", Name: "nodes"}},
		},
		{
			name:       "a qualified name keeps its schema",
			statements: []string{`CREATE SEQUENCE "public"."order_seq" START 1;`},
			want:       []schemacensus.Emission{{Kind: "sequence", Name: "public.order_seq"}},
		},
		{
			name:       "SQLite's virtual table",
			statements: []string{`CREATE VIRTUAL TABLE "t" USING fts5(body);`},
			want:       []schemacensus.Emission{{Kind: "table", Name: "t"}},
		},
		{
			name:       "SQL Server's create-or-alter",
			statements: []string{"CREATE OR ALTER PROCEDURE [do_it]\nAS\nSELECT 1;"},
			want:       []schemacensus.Emission{{Kind: "procedure", Name: "do_it"}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			emitted := schemacensus.EmissionsOf(test.statements)

			c.Assert(emitted.Objects, qt.DeepEquals, test.want)
			c.Assert(emitted.Unclassified, qt.HasLen, 0)
		})
	}
}

// TestEmissions_DuplicatesNamesWhatWasEmittedTwice is the control the corpus
// assertion cannot supply.
//
// The corpus reports zero duplicates, which is the answer a checker that
// cannot see one gives too. Planting the shape the invariant forbids is what
// separates them, and the shape is the one #2583 produced: a constraint
// written into the CREATE TABLE body and added again afterwards.
func TestEmissions_DuplicatesNamesWhatWasEmittedTwice(t *testing.T) {
	c := qt.New(t)

	emitted := schemacensus.EmissionsOf([]string{
		`CREATE TABLE "nodes" ("id" BIGINT, "parent_id" BIGINT, CONSTRAINT "fk_nodes_parent" FOREIGN KEY ("parent_id") REFERENCES "nodes"("id"));`,
		`ALTER TABLE "nodes" ADD CONSTRAINT "fk_nodes_parent" FOREIGN KEY ("parent_id") REFERENCES "nodes"("id");`,
	})

	c.Assert(emitted.Duplicates(), qt.DeepEquals,
		[]string{"constraint nodes.fk_nodes_parent emitted 2 times"})
}

// TestEmissions_TwoTablesMayShareAConstraintName is the discrimination the
// control above does not make.
//
// A checker keying a constraint by its bare name would report this pair as a
// duplicate, and PostgreSQL, MySQL and SQL Server all accept it: a constraint
// belongs to its table. Without this row, scoping the name could be dropped and
// every test here would still pass.
func TestEmissions_TwoTablesMayShareAConstraintName(t *testing.T) {
	c := qt.New(t)

	emitted := schemacensus.EmissionsOf([]string{
		`ALTER TABLE "a" ADD CONSTRAINT "fk_parent" FOREIGN KEY ("p") REFERENCES "a"("id");`,
		`ALTER TABLE "b" ADD CONSTRAINT "fk_parent" FOREIGN KEY ("p") REFERENCES "b"("id");`,
	})

	c.Assert(emitted.Duplicates(), qt.HasLen, 0)
	c.Assert(emitted.Objects, qt.HasLen, 2)
}

// TestEmissions_OneObjectSpelledTwoWaysIsOneObject pins the normalization.
//
// The corpus renders one declaration on ten dialects, so the same object
// arrives quoted three ways. A comparison holding the quoting would report a
// PostgreSQL duplicate and miss the MySQL one.
func TestEmissions_OneObjectSpelledTwoWaysIsOneObject(t *testing.T) {
	c := qt.New(t)

	emitted := schemacensus.EmissionsOf([]string{
		`CREATE TABLE "Nodes" ("id" BIGINT);`,
		"CREATE TABLE `nodes` (`id` BIGINT);",
		`CREATE TABLE [NODES] ([id] BIGINT);`,
	})

	c.Assert(emitted.Duplicates(), qt.DeepEquals, []string{"table nodes emitted 3 times"})
}
