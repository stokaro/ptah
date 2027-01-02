package mysqllike_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/dialect/timescaledb/tsast"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/engine/builtin"
)

// This census drives each node kind through builtin.RenderSQL for MySQL and
// for MariaDB. That is the entry point `ptah schema render` uses: it accepts
// the node onto the validating renderer, which hands it to this renderer's
// dispatch.

// engines are the dialects this renderer writes.
var engines = []string{"mysql", "mariadb"}

// wants is what each engine makes of one node, by dialect name.
type wants map[string]string

// both is one answer the two engines share.
func both(text string) wants {
	return wants{"mysql": text, "mariadb": text}
}

// named is one sentence that names the engine: DIALECT stands for its dialect
// name, and UPPER for the same name in capitals.
func named(text string) wants {
	answers := make(wants, len(engines))
	for _, dialect := range engines {
		answers[dialect] = strings.NewReplacer("DIALECT", dialect, "UPPER", strings.ToUpper(dialect)).Replace(text)
	}
	return answers
}

// censusRow is one node kind and what the two targets make of it.
type censusRow struct {
	// kind is the node type name, without the ast. prefix. It labels the
	// subtest and is what the two controls below count and check against the
	// node beside it.
	kind string
	node ast.Node
	want wants
}

// renderedKinds lists every node kind the two engines answer without an error,
// with the exact SQL or refusal comment they write.
//
// A refusal comment is output, not a failure: the render continues and the
// caller gets a line naming what was skipped. The kinds that abort the render
// instead are in refusedKinds.
func renderedKinds() []censusRow {
	return []censusRow{
		{
			// MariaDB has sequences, so nothing refuses this node, and an ALTER
			// SEQUENCE that changes no attribute has nothing to write.
			kind: "AlterSequenceNode",
			node: ast.NewAlterSequence("seq1"),
			want: wants{"mysql": "-- ALTER SEQUENCE seq1 not supported in mysql\n", "mariadb": ""},
		},
		{
			kind: "AlterTableDisableRLSNode",
			node: ast.NewAlterTableDisableRLS("users"),
			want: named("-- UPPER: DISABLE ROW LEVEL SECURITY on users is not generated for this target; skipped.\n"),
		},
		{
			kind: "AlterTableEnableRLSNode",
			node: ast.NewAlterTableEnableRLS("users"),
			want: named("-- UPPER: ENABLE ROW LEVEL SECURITY on users is not generated for this target; skipped.\n"),
		},
		{
			kind: "AlterTableNode",
			node: &ast.AlterTableNode{
				Name:       "users",
				Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: ast.NewColumn("email", "VARCHAR(255)")}},
			},
			want: both("ALTER TABLE `users` ADD COLUMN `email` VARCHAR(255);\n\n"),
		},
		{
			kind: "AlterTypeNode",
			node: ast.NewAlterType("mood"),
			want: named("-- UPPER does not support ALTER TYPE - type changes are handled through ALTER TABLE MODIFY COLUMN\n"),
		},
		{
			kind: "CommentNode",
			node: ast.NewComment("a note"),
			want: both("-- a note\n"),
		},
		{
			kind: "CreateDatabaseNode",
			node: ast.NewCreateDatabase("appdb"),
			want: both("CREATE DATABASE `appdb`;\n"),
		},
		{
			// Both engines have CREATE FUNCTION, so a `not supported` line here
			// would be wrong.
			kind: "CreateFunctionNode",
			node: &ast.CreateFunctionNode{Name: "touch", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1"},
			want: both("CREATE FUNCTION `touch`() RETURNS int DETERMINISTIC RETURN 1;\n"),
		},
		{
			kind: "CreatePolicyNode",
			node: ast.NewCreatePolicy("p1", "users"),
			want: named("-- UPPER: CREATE POLICY p1 is not generated for this target; skipped.\n"),
		},
		{
			kind: "CreateRoleNode",
			node: ast.NewCreateRole("app_role"),
			want: both("CREATE ROLE IF NOT EXISTS `app_role`;\n"),
		},
		{
			kind: "CreateSchemaNode",
			node: ast.NewCreateSchema("app"),
			want: both("CREATE SCHEMA `app`;\n"),
		},
		{
			// The capability split: TestSequenceCapabilitySplit holds the pair.
			kind: "CreateSequenceNode",
			node: ast.NewCreateSequence("seq1"),
			want: wants{"mysql": "-- CREATE SEQUENCE seq1 not supported in mysql\n", "mariadb": "CREATE SEQUENCE `seq1`;\n"},
		},
		{
			kind: "CreateTableNode",
			node: censusTable(),
			want: both("CREATE TABLE `users` (\n  `id` INT\n);\n\n"),
		},
		{
			kind: "CreateTriggerNode",
			node: &ast.CreateTriggerNode{
				Name: "trg1", Table: "users", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.id = NEW.id",
			},
			want: both("CREATE TRIGGER `trg1` BEFORE INSERT ON `users` FOR EACH ROW SET NEW.id = NEW.id;\n"),
		},
		{
			kind: "CreateTypeNode",
			node: ast.NewCreateType("mood", ast.NewEnumTypeDef("happy", "sad")),
			want: named("-- UPPER: CREATE TYPE mood is not generated for this target; skipped.\n"),
		},
		{
			kind: "CreateViewNode",
			node: &ast.CreateViewNode{Name: "v1", Body: "SELECT 1"},
			want: both("CREATE VIEW `v1` AS\nSELECT 1\n;\n"),
		},
		{
			kind: "DropFunctionNode",
			node: ast.NewDropFunction("touch"),
			want: both("DROP FUNCTION `touch`;\n"),
		},
		{
			kind: "DropIndexNode",
			node: &ast.DropIndexNode{Name: "idx_users_email", Table: "users"},
			want: both("DROP INDEX `idx_users_email` ON `users`;\n"),
		},
		{
			kind: "DropPolicyNode",
			node: ast.NewDropPolicy("p1", "users"),
			want: named("-- UPPER: DROP POLICY p1 is not generated for this target; skipped.\n"),
		},
		{
			kind: "DropRoleNode",
			node: ast.NewDropRole("app_role"),
			want: both("DROP ROLE `app_role`;\n"),
		},
		{
			kind: "DropSequenceNode",
			node: ast.NewDropSequence("seq1"),
			want: wants{"mysql": "-- DROP SEQUENCE seq1 not supported in mysql\n", "mariadb": "DROP SEQUENCE `seq1`;\n"},
		},
		{
			kind: "DropTableNode",
			node: ast.NewDropTable("users"),
			want: both("DROP TABLE `users`;\n"),
		},
		{
			kind: "DropTriggerNode",
			node: &ast.DropTriggerNode{Name: "trg1", Table: "users"},
			want: both("DROP TRIGGER `trg1`;\n"),
		},
		{
			kind: "DropTypeNode",
			node: ast.NewDropType("mood"),
			want: named("-- UPPER: DROP TYPE mood is not generated for this target; skipped.\n"),
		},
		{
			kind: "DropViewNode",
			node: ast.NewDropView("v1"),
			want: both("DROP VIEW `v1`;\n"),
		},
		{
			// An enumeration is written inline on the column, so a standalone
			// enum node has nothing of its own to write.
			kind: "EnumNode",
			node: ast.NewEnum("mood", "happy", "sad"),
			want: both(""),
		},
		{
			kind: "GrantPrivilegeNode",
			node: ast.NewGrantPrivilege("app_role", "TABLE", "users", []string{"SELECT"}),
			want: both("GRANT SELECT ON `users` TO `app_role`;\n"),
		},
		{
			kind: "IndexNode",
			node: ast.NewIndex("idx_users_email", "users", "email"),
			want: both("CREATE INDEX `idx_users_email` ON `users` (`email`);\n"),
		},
		{
			kind: "RawSQLNode",
			node: ast.NewRawSQL("SELECT 1;"),
			want: both("SELECT 1;\n"),
		},
		{
			kind: "RevokePrivilegeNode",
			node: ast.NewRevokePrivilege("app_role", "TABLE", "users", []string{"SELECT"}),
			want: both("REVOKE SELECT ON `users` FROM `app_role`;\n"),
		},
	}
}

// refusedKinds lists every node kind that aborts a render, with the message it
// aborts on. A refusal returns no SQL at all.
func refusedKinds() []censusRow {
	return []censusRow{
		{
			// The TimescaleDB nodes left core/ast for owner payloads in this
			// envelope. A backend that does not compose their owner refuses
			// them through the common extension boundary.
			kind: "ExtensionStatement",
			node: &ast.ExtensionStatement{Payload: &tsast.CreateHypertable{Table: "events", Hypertable: tsschema.DesiredHypertable{Column: "ts"}}},
			want: named(`target "DIALECT" does not support extension "ptah.run/timescaledb/create-hypertable" in role "statement"`),
		},
		{
			kind: "AlterIndexNode",
			node: &ast.AlterIndexNode{Name: "ix", NewName: "other"},
			want: named("unsupported feature: DIALECT: ALTER INDEX ix RENAME TO other is PostgreSQL's statement, " +
				"and this renderer does not write it"),
		},
		{
			kind: "AlterRoleNode",
			node: ast.NewAlterRole("app_role"),
			want: named(`unsupported feature: DIALECT: role "app_role" declares an altered attribute, which a role does ` +
				"not carry here; a principal that logs in is a USER here, and Ptah does not manage users"),
		},
		{
			kind: "CreateMaterializedViewNode",
			node: &ast.CreateMaterializedViewNode{Name: "mv1", Body: "SELECT 1"},
			want: named("unsupported feature: DIALECT: CREATE MATERIALIZED VIEW mv1: materialized views are not " +
				"supported by MySQL or MariaDB; remove matview definitions for this target"),
		},
		{
			kind: "DropMaterializedViewNode",
			node: ast.NewDropMaterializedView("mv1"),
			want: named("unsupported feature: DIALECT: DROP MATERIALIZED VIEW mv1: materialized views are not " +
				"supported by MySQL or MariaDB; remove matview definitions for this target"),
		},
		{
			kind: "RefreshMaterializedViewNode",
			node: ast.NewRefreshMaterializedView("mv1"),
			want: named("unsupported feature: DIALECT: REFRESH MATERIALIZED VIEW mv1: materialized views are not " +
				"supported by MySQL or MariaDB; remove matview definitions for this target"),
		},
		{
			kind: "AlterViewOptionsNode",
			node: ast.NewAlterViewOptions("v1", false).SetOptions([]string{"security_invoker=true"}),
			want: named(`changing the options of view "v1", which requires target capability view_options, unavailable on this DIALECT target`),
		},
		{
			kind: "UpsertNode",
			node: &ast.UpsertNode{
				Table: "users", InsertColumns: []string{"id"}, Values: []string{"1"}, MatchColumns: []string{"id"},
			},
			want: named("unsupported feature: DIALECT: upsert rendering is not implemented"),
		},
	}
}

// carriedKinds lists the node kinds that are part of a statement: a table or an
// ALTER TABLE carries each, and it is rendered there.
func carriedKinds() []censusRow {
	return []censusRow{
		{
			kind: "ColumnNode",
			node: ast.NewColumn("email", "VARCHAR(255)"),
			want: named(`(?s).*DIALECT: \*ast\.ColumnNode renders as part of the statement that carries it, not on its own`),
		},
		{
			kind: "ConstraintNode",
			node: ast.NewUniqueConstraint("uq_users_email", "email"),
			want: named(`(?s).*DIALECT: \*ast\.ConstraintNode renders as part of the statement that carries it, not on its own`),
		},
	}
}

// censusTable is the CREATE TABLE fixture, built where a composite literal
// cannot express it.
func censusTable() *ast.CreateTableNode {
	table := ast.NewCreateTable("users")
	table.AddColumn(ast.NewColumn("id", "INT"))
	return table
}

// TestDispatch_EveryNodeKindCensus_HappyPath pins what each node kind renders
// through the public render path.
//
// The value of the row is the whole output, not a fragment: a case that writes
// nothing gives an empty string, which a substring check could still accept.
func TestDispatch_EveryNodeKindCensus_HappyPath(t *testing.T) {
	for _, dialect := range engines {
		for _, row := range renderedKinds() {
			t.Run(dialect+"/"+row.kind, func(t *testing.T) {
				c := qt.New(t)

				sql, err := builtin.RenderSQL(dialect, row.node)

				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, row.want[dialect])
			})
		}
	}
}

// TestDispatch_EveryNodeKindCensus_FailurePath pins the node kinds the two
// engines cannot render. Each aborts the render rather than writing a skipped
// comment, and the census records that outcome rather than leaving the kind
// out.
func TestDispatch_EveryNodeKindCensus_FailurePath(t *testing.T) {
	for _, dialect := range engines {
		for _, row := range refusedKinds() {
			t.Run(dialect+"/"+row.kind, func(t *testing.T) {
				c := qt.New(t)

				sql, err := builtin.RenderSQL(dialect, row.node)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, row.want[dialect])
				c.Assert(sql, qt.Equals, "")
			})
		}
	}
}

// TestDispatch_ACarriedKindNeedsItsStatement_FailurePath pins that a part of a
// statement is refused without it, so that the caller does not read an empty
// string as an object the engine skips.
func TestDispatch_ACarriedKindNeedsItsStatement_FailurePath(t *testing.T) {
	for _, dialect := range engines {
		for _, row := range carriedKinds() {
			t.Run(dialect+"/"+row.kind, func(t *testing.T) {
				c := qt.New(t)

				sql, err := builtin.RenderSQL(dialect, row.node)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
				c.Assert(err, qt.ErrorMatches, row.want[dialect])
				c.Assert(sql, qt.Equals, "")
			})
		}
	}
}

// censusKindFloor is how many node kinds the three censuses answer for.
//
// The count is pinned because a table that quietly lost a row reports nothing
// and reads as success, and because ast.Visitor carries one method and holds no
// list of node kinds to compare the census against. It is a ratchet: a kind the
// census starts answering for raises it, and a kind it stops answering for
// reddens this test.
//
// What this number does not measure is whether a node kind reaches any renderer
// at all. [ptah.run/internal/astrouteguard] derives the whole corpus from
// core/ast and owns that question for every dialect at once.
// Default privileges use owner operations through ExtensionNode.
const censusKindFloor = 39

// censusRows is the three censuses joined, which is the set this file answers for.
func censusRows() []censusRow {
	return slices.Concat(renderedKinds(), refusedKinds(), carriedKinds())
}

// TestDispatch_TheCensusCoversEveryNodeKind is the floor under the censuses.
func TestDispatch_TheCensusCoversEveryNodeKind(t *testing.T) {
	c := qt.New(t)

	rows := censusRows()
	covered := make([]string, 0, len(rows))
	for _, row := range rows {
		covered = append(covered, row.kind)
	}
	slices.Sort(covered)
	distinct := slices.Compact(slices.Clone(covered))

	c.Assert(distinct, qt.DeepEquals, covered,
		qt.Commentf("a node kind is censused twice, so the count covers fewer kinds than it reports"))
	c.Assert(len(distinct) >= censusKindFloor, qt.IsTrue,
		qt.Commentf("the census answers for %d node kinds, below the floor of %d", len(distinct), censusKindFloor))
}

// TestDispatch_EachCensusRowNamesItsNode keeps the kind label honest, and holds
// each row to an answer for both engines.
//
// The label is what the floor above counts, so a label that drifted from the
// node beside it leaves the count intact while the census stopped answering for
// the kind it claims.
func TestDispatch_EachCensusRowNamesItsNode(t *testing.T) {
	for _, row := range censusRows() {
		t.Run(row.kind, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(reflect.TypeOf(row.node).Elem().Name(), qt.Equals, row.kind)
			c.Assert(row.want, qt.HasLen, len(engines))
		})
	}
}
