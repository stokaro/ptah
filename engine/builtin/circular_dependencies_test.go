package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin"
)

func TestGetOrderedCreateStatements_MutualForeignKeysUseTwoPhases(t *testing.T) {
	database := mutualForeignKeyDatabase()

	dialects := []string{"postgres", "cockroachdb", "yugabytedb", "mysql", "mariadb", "sqlserver"}
	for _, dialect := range dialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(database, dialect)
			c.Assert(err, qt.IsNil)

			sql := strings.Join(statements, "\n")
			c.Assert(statements, qt.HasLen, 4)
			c.Assert(strings.Count(sql, "CREATE TABLE"), qt.Equals, 2)
			c.Assert(strings.Count(sql, "ALTER TABLE"), qt.Equals, 2)
			c.Assert(strings.Count(sql, "FOREIGN KEY"), qt.Equals, 2)
			c.Assert(statements[0], qt.Not(qt.Contains), "FOREIGN KEY")
			c.Assert(statements[1], qt.Not(qt.Contains), "FOREIGN KEY")
		})
	}
}

func TestGetOrderedCreateStatements_SQLiteKeepsMutualForeignKeysInline(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(mutualForeignKeyDatabase(), "sqlite")

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 2)
	sql := strings.Join(statements, "\n")
	c.Assert(strings.Count(sql, "CREATE TABLE"), qt.Equals, 2)
	c.Assert(strings.Count(sql, "REFERENCES"), qt.Equals, 2)
	c.Assert(sql, qt.Not(qt.Contains), "ALTER TABLE")
}

// sameSchemaReferenceDatabase declares app.users and app.orders, whose
// user_id references users without a schema.
func sameSchemaReferenceDatabase() *schemamodel.Database {
	database := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "app"}},
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "app", Name: "users"},
			{StructName: "Order", Schema: "app", Name: "orders"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "user_id", Type: "INTEGER", Foreign: "users(id)"},
		},
	}
	schemamodel.Finalize(database)
	return database
}

// TestGetOrderedCreateStatements_QualifiesSameSchemaForeignKeys renders a
// reference without a schema from a table of app as app.users on MySQL, which
// reads such a reference in the referencing table's database.
func TestGetOrderedCreateStatements_QualifiesSameSchemaForeignKeys(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(sameSchemaReferenceDatabase(), "mysql")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "REFERENCES `app`.`users`")
}

// TestGetOrderedCreateStatements_SessionSchemaReference_FailurePath refuses the
// same document on PostgreSQL, which reads users in the session's default
// schema, where the document declares no such table. The refusal names the
// qualified reference that reaches app.users. Rendered as app.users, the key
// differs from the one the next comparison reads in public, and that plan
// moves the key (stokaro/ptah#7459).
func TestGetOrderedCreateStatements_SessionSchemaReference_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(sameSchemaReferenceDatabase(), "postgres")

	c.Assert(err, qt.ErrorMatches, `invalid foreign key: field "user_id" references unknown table "users"; `+
		`the target reads a reference without a schema in the session's default schema public, `+
		`and the schema declares users in app: write app.users to name it`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_ValidatesMaterializedEmbeddedForeignKey(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Tenant", Name: "tenants"},
			{StructName: "Order", Name: "orders"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Tenant", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Order", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Ownership", Name: "tenant_id", Type: "INTEGER", Foreign: "tenants(id)"},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{{
			StructName:       "Order",
			EmbeddedTypeName: "Ownership",
			Mode:             "inline",
		}},
	}

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, `FOREIGN KEY ("tenant_id") REFERENCES "tenants"("id")`)
}

func TestGetOrderedCreateStatements_CompositeSelfForeignKeyIsEmittedOnce(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Node", Name: "nodes"}},
		Fields: []schemamodel.Field{
			{StructName: "Node", Name: "tenant_id", Type: "INTEGER", Primary: true},
			{StructName: "Node", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Node", Name: "parent_id", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:     "Node",
			Type:           "FOREIGN KEY",
			Columns:        []string{"tenant_id", "parent_id"},
			ForeignTable:   "nodes",
			ForeignColumns: []string{"tenant_id", "id"},
		}},
	}
	schemamodel.Finalize(database)

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.IsNil)
	sql := strings.Join(statements, "\n")
	c.Assert(strings.Count(sql, "FOREIGN KEY"), qt.Equals, 1)
	c.Assert(sql, qt.Contains, `FOREIGN KEY ("tenant_id", "parent_id") REFERENCES "nodes"("tenant_id", "id")`)
	c.Assert(sql, qt.Not(qt.Contains), `"tenant_id,parent_id"`)
}

func TestGetOrderedCreateStatements_ForeignKeysDisabled_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
	}{
		{name: "postgres", dialect: "postgres", caps: capability.Postgres17().With(capability.ForeignKeysRequireUniqueReference, false).With(capability.ForeignKeys, false)},
		{name: "mysql", dialect: "mysql", caps: capability.MySQL84().With(capability.ForeignKeysRequireUniqueReference, false).With(capability.ForeignKeys, false)},
		{name: "mariadb", dialect: "mariadb", caps: capability.MariaDB1011().With(capability.ForeignKeysRequireIndexedReference, false).With(capability.ForeignKeys, false)},
		{name: "sqlite", dialect: "sqlite", caps: capability.SQLite3().With(capability.ForeignKeysRequireUniqueReference, false).With(capability.ForeignKeys, false)},
		{name: "sqlserver", dialect: "sqlserver", caps: capability.SQLServer2022().With(capability.ForeignKeysRequireUniqueReference, false).With(capability.ForeignKeys, false)},
		{name: "clickhouse", dialect: "clickhouse", caps: capability.ClickHouse24()},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(mutualForeignKeyDatabase(), test.dialect, test.caps)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.dialect+` does not support foreign keys`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_NilDatabase_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(nil, "postgres")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, "cannot render a nil database schema")
	c.Assert(statements, qt.IsNil)
}

func TestValidateSchema_HappyPath(t *testing.T) {
	c := qt.New(t)

	err := builtin.ValidateSchema(mutualForeignKeyDatabase(), "postgres")

	c.Assert(err, qt.IsNil)
}

func TestValidateSchemaWithCapabilities_HappyPath(t *testing.T) {
	c := qt.New(t)

	err := builtin.ValidateSchemaWithCapabilities(
		mutualForeignKeyDatabase(),
		"mysql",
		capability.MySQL84(),
	)

	c.Assert(err, qt.IsNil)
}

func TestValidateSchema_FailurePath(t *testing.T) {
	t.Run("nil database", func(t *testing.T) {
		c := qt.New(t)
		err := builtin.ValidateSchema(nil, "postgres")
		c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
		c.Assert(err, qt.ErrorMatches, "cannot validate a nil database schema")
	})

	t.Run("unsupported dialect", func(t *testing.T) {
		c := qt.New(t)
		err := builtin.ValidateSchema(mutualForeignKeyDatabase(), "db2")
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	})

	t.Run("foreign keys disabled", func(t *testing.T) {
		c := qt.New(t)
		err := builtin.ValidateSchemaWithCapabilities(
			mutualForeignKeyDatabase(),
			"postgres",
			capability.Postgres17().
				With(capability.ForeignKeysRequireUniqueReference, false).
				With(capability.ForeignKeys, false),
		)
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	})
}

func TestGetOrderedCreateStatements_CompositeForeignKeyCardinalityMismatch_FailurePath(t *testing.T) {
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "Child", Name: "children"},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:     "Child",
			Name:           "fk_children_parents",
			Type:           "FOREIGN KEY",
			Columns:        []string{"tenant_id", "parent_id"},
			ForeignTable:   "parents",
			ForeignColumns: []string{"id"},
		}},
	}

	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb", "mysql", "mariadb", "sqlite", "sqlserver"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(database, dialect)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key constraint "fk_children_parents": 2 local columns and 1 referenced columns`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_ReferentialAction_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		onDelete string
		onUpdate string
		wantErr  string
	}{
		{name: "mysql set default", dialect: "mysql", onDelete: "SET DEFAULT", wantErr: "mysql does not support ON DELETE SET DEFAULT"},
		{name: "mariadb set default", dialect: "mariadb", onUpdate: "SET DEFAULT", wantErr: "mariadb does not support ON UPDATE SET DEFAULT"},
		{name: "unknown postgres action", dialect: "postgres", onDelete: "ARCHIVE", wantErr: "postgres does not support ON DELETE ARCHIVE"},
		{name: "oracle on update cascade", dialect: "oracle", onUpdate: "CASCADE", wantErr: "oracle does not support ON UPDATE CASCADE"},
		{name: "oracle on update set null", dialect: "oracle", onUpdate: "SET NULL", wantErr: "oracle does not support ON UPDATE SET NULL"},
		{name: "oracle on update set default", dialect: "oracle", onUpdate: "SET DEFAULT", wantErr: "oracle does not support ON UPDATE SET DEFAULT"},
		{name: "oracle on update beside an on delete it takes", dialect: "oracle", onDelete: "CASCADE", onUpdate: "CASCADE", wantErr: "oracle does not support ON UPDATE CASCADE"},
		{name: "oracle on delete set default", dialect: "oracle", onDelete: "SET DEFAULT", wantErr: "oracle does not support ON DELETE SET DEFAULT"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := foreignKeyActionDatabase(test.onDelete, test.onUpdate)
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestGetOrderedCreateStatements_OracleActions holds the actions Oracle takes.
// It has no word for NO ACTION and RESTRICT, which a key without a clause does.
func TestGetOrderedCreateStatements_OracleActions(t *testing.T) {
	tests := []struct {
		name     string
		onDelete string
		onUpdate string
		want     string
	}{
		{name: "no action", onDelete: "NO ACTION", onUpdate: "NO_ACTION", want: "REFERENCES parents (id);"},
		{name: "restrict", onDelete: "RESTRICT", onUpdate: "restrict", want: "REFERENCES parents (id);"},
		{name: "cascade", onDelete: "CASCADE", want: "REFERENCES parents (id) ON DELETE CASCADE;"},
		{name: "set null", onDelete: "SET_NULL", onUpdate: "NO ACTION", want: "REFERENCES parents (id) ON DELETE SET NULL;"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(foreignKeyActionDatabase(test.onDelete, test.onUpdate), "oracle")
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}

func TestGetOrderedCreateStatements_SQLServerNormalizesRestrict(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(foreignKeyActionDatabase("RESTRICT", "RESTRICT"), "sqlserver")

	c.Assert(err, qt.IsNil)
	sql := strings.Join(statements, "\n")
	c.Assert(sql, qt.Contains, "ON DELETE NO ACTION")
	c.Assert(sql, qt.Contains, "ON UPDATE NO ACTION")
	c.Assert(sql, qt.Not(qt.Contains), "RESTRICT")
}

func TestGetOrderedCreateStatements_NormalizesAtlasActionTokens(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(
		foreignKeyActionDatabase("NO_ACTION", "SET_NULL"),
		"postgres",
	)

	c.Assert(err, qt.IsNil)
	sql := strings.Join(statements, "\n")
	c.Assert(sql, qt.Contains, "ON DELETE NO ACTION")
	c.Assert(sql, qt.Contains, "ON UPDATE SET NULL")
	c.Assert(sql, qt.Not(qt.Contains), "NO_ACTION")
	c.Assert(sql, qt.Not(qt.Contains), "SET_NULL")
}

// TestGetOrderedCreateStatements_NormalizesAtlasActionTokensEveryDialect pins the
// underscore spelling an HCL schema file carries (on_delete = SET_NULL) to the
// spaced keywords SQL actually defines, on every dialect that renders a
// referential action rather than on postgres alone.
//
// The spelling matters because neither engine parses the underscore form. Run
// against PostgreSQL 17.10, `ALTER TABLE ... ON DELETE SET_NULL` answers
// `ERROR: syntax error at or near "SET_NULL"`, and against MySQL 9.7.2
// `ON DELETE SET_DEFAULT` answers `ERROR 1064 (42000) ... near 'SET_DEFAULT'`.
// A renderer that passes the token through therefore emits DDL no server
// accepts, which is why the assertion is on the emitted keywords and not merely
// on a successful render.
func TestGetOrderedCreateStatements_NormalizesAtlasActionTokensEveryDialect(t *testing.T) {
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb", "mysql", "mariadb", "sqlite", "sqlserver"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(
				foreignKeyActionDatabase("SET_NULL", "NO_ACTION"),
				dialect,
			)

			c.Assert(err, qt.IsNil)
			sql := strings.Join(statements, "\n")
			c.Assert(sql, qt.Contains, "ON DELETE SET NULL")
			c.Assert(sql, qt.Contains, "ON UPDATE NO ACTION")
			c.Assert(sql, qt.Not(qt.Contains), "SET_NULL")
			c.Assert(sql, qt.Not(qt.Contains), "NO_ACTION")
		})
	}
}

// TestGetOrderedCreateStatements_UnderscoreActionReachesDialectGate_FailurePath
// pins that the underscore spelling is normalized BEFORE the per-dialect
// capability gate rather than after it.
//
// Widening the accepted set to include the underscore tokens is the cheaper
// wrong fix for "ptah refuses SET_NULL": it compiles, it clears the reported
// symptom, and it renders at exit 0. What it also does is route SET_DEFAULT
// past the MySQL-family refusal, so the spelling that no server parses reaches
// a server that would have refused the action even spelled correctly.
func TestGetOrderedCreateStatements_UnderscoreActionReachesDialectGate_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		onDelete string
		onUpdate string
		wantErr  string
	}{
		{name: "mysql set default", dialect: "mysql", onDelete: "SET_DEFAULT", wantErr: "mysql does not support ON DELETE SET DEFAULT"},
		{name: "mariadb set default", dialect: "mariadb", onUpdate: "SET_DEFAULT", wantErr: "mariadb does not support ON UPDATE SET DEFAULT"},
		{name: "unknown underscore token", dialect: "postgres", onDelete: "SET_ARCHIVE", wantErr: "postgres does not support ON DELETE SET ARCHIVE"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := foreignKeyActionDatabase(test.onDelete, test.onUpdate)

			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_UnnamedForeignKeyNamesAreUnique(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "FirstParent", Name: "first_parents"},
			{StructName: "SecondParent", Name: "second_parents"},
			{StructName: "Child", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "FirstParent", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "SecondParent", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Child", Name: "parent_id", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "Child", Type: "FOREIGN KEY", Columns: []string{"parent_id"}, ForeignTable: "first_parents", ForeignColumns: []string{"id"}},
			{StructName: "Child", Type: "FOREIGN KEY", Columns: []string{"parent_id"}, ForeignTable: "second_parents", ForeignColumns: []string{"id"}},
		},
	}

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 5)
	firstName := alterConstraintName(statements[3])
	secondName := alterConstraintName(statements[4])
	c.Assert(firstName, qt.Not(qt.Equals), secondName)
	c.Assert(statements[3], qt.Contains, `REFERENCES "first_parents"`)
	c.Assert(statements[4], qt.Contains, `REFERENCES "second_parents"`)
}

func TestGetOrderedCreateStatements_MySQLFamilyIndexesPrecedeForeignKeys(t *testing.T) {
	database := indexedForeignKeyDatabase()
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
	}{
		{name: "mysql 8.0", dialect: "mysql", caps: capability.MySQL8019()},
		{name: "mariadb", dialect: "mariadb", caps: capability.MariaDB1011()},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(database, test.dialect, test.caps)
			c.Assert(err, qt.IsNil)

			sql := strings.Join(statements, "\n")
			parentIndex := strings.Index(sql, "idx_parents_tenant_code")
			childIndex := strings.Index(sql, "idx_children_tenant_parent_code")
			foreignKey := strings.Index(sql, "fk_children_parents")
			c.Assert(parentIndex, qt.Not(qt.Equals), -1)
			c.Assert(childIndex, qt.Not(qt.Equals), -1)
			c.Assert(foreignKey, qt.Not(qt.Equals), -1)
			c.Assert(parentIndex < foreignKey, qt.IsTrue)
			c.Assert(childIndex < foreignKey, qt.IsTrue)
		})
	}
}

func TestGetOrderedCreateStatements_MySQL84RejectsNonuniqueReferencedKey(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(indexedForeignKeyDatabase(), "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `mysql requires referenced columns tenant_id, code on table "parents" to be declared unique: a primary key, UNIQUE constraint or unique index must key exactly those columns in that order`)
	c.Assert(statements, qt.IsNil)
}

func TestRenderSQLWithCapabilities_DirectASTForeignKeysDisabled_FailurePath(t *testing.T) {
	node := foreignKeyAlterNode("CASCADE", "")
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
	}{
		{
			name:    "postgres",
			dialect: "postgres",
			caps: capability.Postgres17().
				With(capability.ForeignKeysRequireUniqueReference, false).
				With(capability.ForeignKeys, false),
		},
		{
			name:    "mysql",
			dialect: "mysql",
			caps: capability.MySQL84().
				With(capability.ForeignKeysRequireUniqueReference, false).
				With(capability.ForeignKeys, false),
		},
		{
			name:    "clickhouse",
			dialect: "clickhouse",
			caps:    capability.ClickHouse24(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQLWithCapabilities(test.dialect, test.caps, node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.dialect+` does not support foreign keys`)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestRenderSQLWithCapabilities_DirectASTNormalizesCloneOnly(t *testing.T) {
	c := qt.New(t)
	node := foreignKeyAlterNode("restrict", "restrict")
	operation := node.Operations[0].(*ast.AddConstraintOperation)

	sql, err := builtin.RenderSQLWithCapabilities("sqlserver", capability.SQLServer2022(), node)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ON DELETE NO ACTION")
	c.Assert(sql, qt.Contains, "ON UPDATE NO ACTION")
	c.Assert(operation.Constraint.Reference.OnDelete, qt.Equals, "restrict")
	c.Assert(operation.Constraint.Reference.OnUpdate, qt.Equals, "restrict")
}

func TestRenderSQL_DirectColumnSetNullRequiresNullableColumn_FailurePath(t *testing.T) {
	c := qt.New(t)
	column := ast.NewColumn("parent_id", "INTEGER").
		SetNotNull().
		SetForeignKey("parents", "id", "fk_children_parent")
	column.ForeignKey.OnDelete = "set null"

	sql, err := builtin.RenderSQL("mysql", column)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: column "parent_id" uses SET NULL but is NOT NULL`)
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQL_DirectTableConstraintSetNullRequiresNullableColumns_FailurePath(t *testing.T) {
	c := qt.New(t)
	reference := &ast.ForeignKeyRef{Table: "parents", Column: "id", OnUpdate: "SET NULL"}
	table := ast.NewCreateTable("children").
		AddColumn(ast.NewColumn("parent_id", "INTEGER").SetNotNull()).
		AddConstraint(ast.NewForeignKeyConstraint("fk_children_parent", []string{"parent_id"}, reference))

	sql, err := builtin.RenderSQL("mysql", table)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign key on "children"\."parent_id" uses SET NULL but the local column is NOT NULL`)
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQL_DirectTableConstraintSetNullAcceptsNullableColumns(t *testing.T) {
	c := qt.New(t)
	reference := &ast.ForeignKeyRef{Table: "parents", Column: "id", OnDelete: "set null"}
	table := ast.NewCreateTable("children").
		AddColumn(ast.NewColumn("parent_id", "INTEGER")).
		AddConstraint(ast.NewForeignKeyConstraint("fk_children_parent", []string{"parent_id"}, reference))

	sql, err := builtin.RenderSQL("postgres", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ON DELETE SET NULL")
}

func TestRenderSQLWithCapabilities_DirectASTCardinalityMismatch_FailurePath(t *testing.T) {
	c := qt.New(t)
	node := foreignKeyAlterNode("", "")
	operation := node.Operations[0].(*ast.AddConstraintOperation)
	operation.Constraint.Columns = []string{"tenant_id", "parent_id"}

	sql, err := builtin.RenderSQLWithCapabilities("postgres", capability.Postgres17(), node)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign key has 2 local columns and 1 referenced columns`)
	c.Assert(sql, qt.Equals, "")
}

func TestStatementList_DirectAcceptPreflightsNestedNodesAtomically_FailurePath(t *testing.T) {
	c := qt.New(t)
	r, err := builtin.NewRenderer("postgres")
	c.Assert(err, qt.IsNil)
	invalid := foreignKeyAlterNode("ARCHIVE", "")
	list := &ast.StatementList{Statements: []ast.Node{
		ast.NewCreateTable("parents").AddColumn(ast.NewColumn("id", "INTEGER").SetPrimary()),
		&ast.StatementList{Statements: []ast.Node{invalid}},
	}}

	err = list.Accept(r)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, "postgres does not support ON DELETE ARCHIVE")
	c.Assert(r.Output(), qt.Equals, "")
}

func TestStatementList_DirectAcceptHonorsForeignKeyCapabilities_FailurePath(t *testing.T) {
	c := qt.New(t)
	caps := capability.Postgres17().
		With(capability.ForeignKeysRequireUniqueReference, false).
		With(capability.ForeignKeys, false)
	r, err := builtin.NewRendererWithCapabilities("postgres", caps)
	c.Assert(err, qt.IsNil)
	list := &ast.StatementList{Statements: []ast.Node{foreignKeyAlterNode("CASCADE", "")}}

	err = list.Accept(r)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, "postgres does not support foreign keys")
	c.Assert(r.Output(), qt.Equals, "")
}

func TestStatementList_DirectAcceptNormalizesCloneOnly(t *testing.T) {
	c := qt.New(t)
	node := foreignKeyAlterNode("restrict", "restrict")
	operation := node.Operations[0].(*ast.AddConstraintOperation)
	r, err := builtin.NewRenderer("sqlserver")
	c.Assert(err, qt.IsNil)
	list := &ast.StatementList{Statements: []ast.Node{node}}

	err = list.Accept(r)

	c.Assert(err, qt.IsNil)
	c.Assert(r.Output(), qt.Contains, "ON DELETE NO ACTION")
	c.Assert(r.Output(), qt.Contains, "ON UPDATE NO ACTION")
	c.Assert(operation.Constraint.Reference.OnDelete, qt.Equals, "restrict")
	c.Assert(operation.Constraint.Reference.OnUpdate, qt.Equals, "restrict")
}

func TestRenderSQL_TypedNilForeignKeyContainers_FailurePath(t *testing.T) {
	var createTable *ast.CreateTableNode
	var alterTable *ast.AlterTableNode
	var column *ast.ColumnNode
	var constraint *ast.ConstraintNode
	tests := []struct {
		name    string
		node    ast.Node
		wantErr string
	}{
		{name: "create table", node: createTable, wantErr: `\*ast\.CreateTableNode is nil`},
		{name: "alter table", node: alterTable, wantErr: `\*ast\.AlterTableNode is nil`},
		{name: "column", node: column, wantErr: `\*ast\.ColumnNode is nil`},
		{name: "constraint", node: constraint, wantErr: `\*ast\.ConstraintNode is nil`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL("postgres", test.node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestRenderSQL_NilASTNode_FailurePath(t *testing.T) {
	c := qt.New(t)

	sql, err := builtin.RenderSQL("postgres", nil)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, "AST node is nil")
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQL_TypedNilGenericASTNode_FailurePath(t *testing.T) {
	c := qt.New(t)
	var index *ast.IndexNode

	sql, err := builtin.RenderSQL("postgres", index)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `\*ast\.IndexNode is nil`)
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQL_NilAlterOperation_FailurePath(t *testing.T) {
	c := qt.New(t)
	node := &ast.AlterTableNode{Name: "children"}
	node.Operations = append(node.Operations, nil)

	sql, err := builtin.RenderSQL("postgres", node)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, "alter-table operation is nil")
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQL_TypedNilAlterOperations_FailurePath(t *testing.T) {
	var dropColumn *ast.DropColumnOperation
	var alterGenerated *ast.AlterGeneratedColumnExpressionOperation
	var dropConstraint *ast.DropConstraintOperation
	var renameColumn *ast.RenameColumnOperation
	var renameTable *ast.RenameTableOperation
	var alterColumn *ast.AlterColumnOperation
	tests := []struct {
		name      string
		operation ast.AlterOperation
	}{
		{name: "drop column", operation: dropColumn},
		{name: "alter generated expression", operation: alterGenerated},
		{name: "drop constraint", operation: dropConstraint},
		{name: "rename column", operation: renameColumn},
		{name: "rename table", operation: renameTable},
		{name: "alter column", operation: alterColumn},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.AlterTableNode{Name: "children", Operations: []ast.AlterOperation{test.operation}}
			sql, err := builtin.RenderSQL("postgres", node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, "alter-table operation is nil")
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestRendererRender_FailedValidationClearsPreviousOutput(t *testing.T) {
	c := qt.New(t)
	r, err := builtin.NewRenderer("postgres")
	c.Assert(err, qt.IsNil)
	valid := ast.NewCreateTable("parents").AddColumn(ast.NewColumn("id", "INTEGER").SetPrimary())

	sql, err := r.Render(valid)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE TABLE")

	sql, err = r.Render(nil)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(sql, qt.Equals, "")
	c.Assert(r.Output(), qt.Equals, "")
}

func TestGetOrderedCreateStatements_UnknownForeignKeyTarget_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Fields: []schemamodel.Field{
			{StructName: "Child", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Child", Name: "parent_id", Type: "INTEGER", Foreign: "missing(id)"},
		},
	}

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: field "parent_id" references unknown table "missing"`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_UnknownForeignKeyColumn_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := mutualForeignKeyDatabase()
	database.Fields[1].Foreign = "right_nodes(missing_id)"

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: referenced table "right_nodes" has no column "missing_id"`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_PartialUniqueIndexIsNotReferencedKey_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := indexedForeignKeyDatabase()
	database.Indexes[0].Unique = true
	database.Indexes[0].Condition = "tenant_id > 0"

	statements, err := builtin.GetOrderedCreateStatements(database, "postgres")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `postgres requires referenced columns tenant_id, code on table "parents" to be declared unique: a primary key, UNIQUE constraint or unique index must key exactly those columns; unique index "idx_parents_tenant_code" has a WHERE clause`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLPrefixIndexIsNotReferencedKey_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := indexedForeignKeyDatabase()
	database.Indexes[0].Fields = nil
	database.Indexes[0].Parts = []schemamodel.IndexPart{
		{Name: "tenant_id"},
		{Name: "code", Prefix: "4"},
	}

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
		database,
		"mysql",
		capability.MySQL8019(),
	)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `mysql requires referenced columns tenant_id, code on table "parents" to be the full leftmost prefix of an index`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MariaDBAllowsIndexedLeftPrefix(t *testing.T) {
	c := qt.New(t)
	database := indexedForeignKeyDatabase()
	database.Fields = append(database.Fields, schemamodel.Field{
		StructName: "Parent",
		Name:       "region_id",
		Type:       "INTEGER",
	})
	database.Indexes[0].Fields = []string{"tenant_id", "code", "region_id"}

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
		database,
		"mariadb",
		capability.MariaDB1011(),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "fk_children_parents")
}

func TestGetOrderedCreateStatements_DuplicateForeignKeyNamesRespectDialectScope_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "mysql database scope", dialect: "mysql"},
		{name: "mariadb database scope", dialect: "mariadb"},
		{name: "sql server schema scope", dialect: "sqlserver"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(
				duplicateForeignKeyNameDatabase(),
				test.dialect,
			)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign-key name "fk_shared_parent" is duplicated in .* constraint namespace`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_PostgresAllowsForeignKeyNamesRepeatedAcrossTables(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(duplicateForeignKeyNameDatabase(), "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Count(strings.Join(statements, "\n"), `CONSTRAINT "fk_shared_parent"`), qt.Equals, 2)
}

func TestGetOrderedCreateStatements_MySQLFamilyRejectsUnsuitableReferencedIndexes_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		caps      capability.Capabilities
		indexType string
		parser    string
	}{
		{name: "mysql fulltext", dialect: "mysql", caps: capability.MySQL8019(), indexType: "FULLTEXT"},
		{name: "mysql spatial", dialect: "mysql", caps: capability.MySQL8019(), indexType: "SPATIAL"},
		{name: "mariadb hash", dialect: "mariadb", caps: capability.MariaDB1011(), indexType: "HASH"},
		{name: "mysql parser", dialect: "mysql", caps: capability.MySQL8019(), parser: "ngram"},
		{name: "mariadb fulltext", dialect: "mariadb", caps: capability.MariaDB1011(), indexType: "FULLTEXT"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := indexedForeignKeyDatabase()
			database.Indexes[0].Type = test.indexType
			database.Indexes[0].Facets = mysqlParserFacets(test.parser)
			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
				database,
				test.dialect,
				test.caps,
			)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.dialect+` requires referenced columns tenant_id, code on table "parents" to be the full leftmost prefix of an index`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_MySQLBTREEReferencedIndex(t *testing.T) {
	c := qt.New(t)
	database := indexedForeignKeyDatabase()
	database.Indexes[0].Type = "BTREE"

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
		database,
		"mysql",
		capability.MySQL8019(),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "fk_children_parents")
}

// TestGetOrderedCreateStatements_SQLiteAcceptsStandaloneUniqueIndex_HappyPath
// references a column a standalone unique index covers. SQLite takes it as the
// parent key: the key is a bare column name, so the index compares it under
// the column's own collation, which is the one SQLite requires.
func TestGetOrderedCreateStatements_SQLiteAcceptsStandaloneUniqueIndex_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[0].Primary = false
	database.Indexes = []schemamodel.Index{{
		StructName: "Parent",
		Name:       "uq_parents_id",
		Fields:     []string{"id"},
		Unique:     true,
	}}

	statements, err := builtin.GetOrderedCreateStatements(database, "sqlite")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, `REFERENCES "parents" ("id")`)
}

// TestGetOrderedCreateStatements_SQLiteRejectsPartialUniqueIndex_FailurePath
// references a column only a partial unique index covers, which SQLite answers
// with "foreign key mismatch" at the first write.
func TestGetOrderedCreateStatements_SQLiteRejectsPartialUniqueIndex_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[0].Primary = false
	database.Indexes = []schemamodel.Index{{
		StructName: "Parent",
		Name:       "uq_parents_id",
		Fields:     []string{"id"},
		Unique:     true,
		Condition:  "id > 0",
	}}

	statements, err := builtin.GetOrderedCreateStatements(database, "sqlite")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `sqlite requires referenced columns id on table "parents" to be declared unique: `+
		`a primary key, UNIQUE constraint or unique index must key exactly those columns; `+
		`unique index "uq_parents_id" has a WHERE clause`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_SQLiteAcceptsInlineUniqueReferencedColumn(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[0].Primary = false
	database.Fields[0].Unique = true

	statements, err := builtin.GetOrderedCreateStatements(database, "sqlite")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, `REFERENCES "parents" ("id")`)
}

func TestGetOrderedCreateStatements_IncompatibleForeignKeyTypes_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		childType string
	}{
		{name: "postgres", dialect: "postgres", childType: "UUID"},
		{name: "mysql", dialect: "mysql", childType: "BIGINT"},
		{name: "mariadb", dialect: "mariadb", childType: "BIGINT"},
		{name: "sql server", dialect: "sqlserver", childType: "BIGINT"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(
				simpleForeignKeyDatabase("INTEGER", test.childType),
				test.dialect,
			)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign-key columns "children"\."parent_id" \(`+test.childType+`\) and "parents"\."id" \(INTEGER\) have incompatible types`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_SQLiteUsesAffinityForForeignKeyTypes(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(
		simpleForeignKeyDatabase("TEXT", "INTEGER"),
		"sqlite",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, `REFERENCES "parents" ("id")`)
}

func TestGetOrderedCreateStatements_MySQLSignednessMismatch_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(
		simpleForeignKeyDatabase("BIGINT UNSIGNED", "BIGINT"),
		"mysql",
	)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*have incompatible types`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLCollationMismatch_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("VARCHAR(64)", "VARCHAR(64)")
	database.Tables[0].Overrides = map[string]map[string]string{"mysql": {"charset": "utf8mb4"}}
	database.Tables[0].Collate = "utf8mb4_bin"
	database.Tables[1].Overrides = map[string]map[string]string{"mysql": {"charset": "utf8mb4"}}
	database.Tables[1].Collate = "utf8mb4_unicode_ci"

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*have incompatible collations "utf8mb4_unicode_ci" and "utf8mb4_bin"`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLIntegerForeignKeyIgnoresTableCharset(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Tables[0].Overrides = map[string]map[string]string{"mysql": {"charset": "latin1"}}
	database.Tables[1].Overrides = map[string]map[string]string{"mysql": {"charset": "utf8mb4"}}

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "FOREIGN KEY")
}

func TestGetOrderedCreateStatements_MySQLEnumDefinitionsMustMatch_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("ENUM", "ENUM")
	database.Fields[0].Enum = []string{"open", "closed"}
	database.Fields[1].Enum = []string{"open", "archived"}

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*have incompatible types`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLGeneratedForeignKeyColumn_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[1].GeneratedExpression = "1"

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: generated columns cannot participate in portable mysql foreign keys: .*`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLStoredGeneratedForeignKeyColumn(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[1].GeneratedExpression = "1"
	database.Fields[1].GeneratedKind = "STORED"
	database.Fields[1].OnDelete = "CASCADE"

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "ON DELETE CASCADE")
}

func TestGetOrderedCreateStatements_MySQLStoredGeneratedForeignKeyAction_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
	database.Fields[1].GeneratedExpression = "1"
	database.Fields[1].GeneratedKind = "STORED"
	database.Fields[1].OnUpdate = "CASCADE"

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: stored generated foreign-key columns do not support ON DELETE NO ACTION ON UPDATE CASCADE`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLStringLengthsMayDiffer(t *testing.T) {
	c := qt.New(t)
	database := simpleForeignKeyDatabase("VARCHAR(64)", "VARCHAR(128)")
	database.Tables[0].Overrides = map[string]map[string]string{"mysql": {"charset": "utf8mb4"}}
	database.Tables[1].Overrides = map[string]map[string]string{"mysql": {"charset": "utf8mb4"}}

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "FOREIGN KEY")
}

func TestGetOrderedCreateStatements_MySQLUnindexableForeignKeyType_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(
		simpleForeignKeyDatabase("TEXT", "TEXT"),
		"mysql",
	)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*have incompatible types`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_MySQLFamilyNonInnoDB_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		engine  string
	}{
		{name: "mysql MyISAM", dialect: "mysql", engine: "MyISAM"},
		{name: "mariadb Aria", dialect: "mariadb", engine: "Aria"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
			database.Tables[0].Engine = test.engine
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key: table "parents" uses storage engine ".*"; .* foreign keys require InnoDB`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_MySQLFamilyEmitsExplicitInnoDB(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "mysql", dialect: "mysql"},
		{name: "mariadb", dialect: "mariadb"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
			database.Tables[0].Overrides = map[string]map[string]string{
				test.dialect: {"engine": ""},
			}
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Count(strings.Join(statements, "\n"), "ENGINE=InnoDB"), qt.Equals, 2)
		})
	}
}

func TestRenderSQL_MySQLFamilyInlineForeignKeyEmitsExplicitInnoDB(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("children").
		AddColumn(ast.NewColumn("id", "INTEGER").SetPrimary()).
		AddColumn(ast.NewColumn("parent_id", "INTEGER").SetForeignKey("parents", "id", "fk_parent"))

	sql, err := builtin.RenderSQL("mysql", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ENGINE=InnoDB")
	c.Assert(table.Options, qt.DeepEquals, make(map[string]string))
}

func TestRenderSQL_MySQLFamilyInlineForeignKeyNonInnoDB_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		engine  string
	}{
		{name: "mysql MyISAM", dialect: "mysql", engine: "MyISAM"},
		{name: "mariadb Aria", dialect: "mariadb", engine: "Aria"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("children").
				AddColumn(ast.NewColumn("parent_id", "INTEGER").SetForeignKey("parents", "id", "fk_parent")).
				SetOption("engine", test.engine)
			sql, err := builtin.RenderSQL(test.dialect, table)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key: table "children" uses storage engine ".*"; .* foreign keys require InnoDB`)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestGetOrderedCreateStatements_SetNullRequiresNullableLocalColumns_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		onDelete string
		onUpdate string
	}{
		{name: "mysql update", dialect: "mysql", onUpdate: "SET NULL"},
		{name: "mariadb delete", dialect: "mariadb", onDelete: "SET NULL"},
		{name: "sqlserver delete", dialect: "sqlserver", onDelete: "SET NULL"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := foreignKeyActionDatabase(test.onDelete, test.onUpdate)
			database.Fields[1].Nullable = false
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign key on "children"\."parent_id" uses SET NULL but the local column is NOT NULL`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_CompositeSetNullRequiresAllLocalColumnsNullable_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := indexedForeignKeyDatabase()
	database.Fields[2].Nullable = true
	database.Constraints[0].OnDelete = "SET NULL"

	statements, err := builtin.GetOrderedCreateStatements(database, "mysql")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `invalid foreign key: foreign key on "children"\."parent_code" uses SET NULL but the local column is NOT NULL`)
	c.Assert(statements, qt.IsNil)
}

func TestGetOrderedCreateStatements_ExplicitForeignKeyIdentifierLimit_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		fkName  string
		wantErr string
	}{
		{name: "postgres bytes", dialect: "postgres", fkName: strings.Repeat("a", 64), wantErr: `.*exceeds the postgres identifier limit of 63 bytes`},
		{name: "postgres multibyte bytes", dialect: "postgres", fkName: strings.Repeat("é", 32), wantErr: `.*exceeds the postgres identifier limit of 63 bytes`},
		{name: "mysql characters", dialect: "mysql", fkName: strings.Repeat("a", 65), wantErr: `.*exceeds the mysql identifier limit of 64 characters`},
		{name: "mariadb characters", dialect: "mariadb", fkName: strings.Repeat("é", 65), wantErr: `.*exceeds the mariadb identifier limit of 64 characters`},
		{name: "sqlserver characters", dialect: "sqlserver", fkName: strings.Repeat("a", 129), wantErr: `.*exceeds the sqlserver identifier limit of 128 characters`},
		{name: "sqlserver multibyte characters", dialect: "sqlserver", fkName: strings.Repeat("界", 129), wantErr: `.*exceeds the sqlserver identifier limit of 128 characters`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
			database.Fields[1].ForeignKeyName = test.fkName
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestGetOrderedCreateStatements_ExplicitForeignKeyIdentifierLimit_HappyPath is
// the control the failure table cannot supply: every row above is refused
// under a byte rule AND under a character rule, so the table passes whichever
// unit the limit is enforced in. These names separate the two. A 100-character
// CJK name is 300 bytes, so a byte rule refuses it on SQL Server and the
// character rule this dialect actually has accepts it; a 31-character accented
// name is 62 bytes, one under PostgreSQL's byte limit, and a character rule
// would accept a 32nd that the byte rule refuses one row above.
//
// SQLite carries no modeled limit at all, and a name no other dialect would
// take proves that is a real absence rather than a table entry nobody reached.
// ClickHouse is the other unlimited dialect and is covered in
// capability.TestIdentifiers_UnlimitedDialects; it has no row here because it
// refuses this fixture's foreign keys outright.
func TestGetOrderedCreateStatements_ExplicitForeignKeyIdentifierLimit_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		fkName  string
	}{
		{name: "sqlserver counts characters not bytes", dialect: "sqlserver", fkName: strings.Repeat("界", 100)},
		{name: "postgres accepts 62 bytes", dialect: "postgres", fkName: strings.Repeat("é", 31)},
		{name: "mysql accepts 64 characters", dialect: "mysql", fkName: strings.Repeat("é", 64)},
		{name: "sqlite models no limit", dialect: "sqlite", fkName: strings.Repeat("a", 300)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := simpleForeignKeyDatabase("INTEGER", "INTEGER")
			database.Fields[1].ForeignKeyName = test.fkName
			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.Not(qt.HasLen), 0)
		})
	}
}

func TestGetOrderedCreateStatements_SchemaScopedForeignKeyNamesTreatDefaultSchemaAsExplicit_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		dialect       string
		defaultSchema string
	}{
		{name: "SQL Server", dialect: "sqlserver", defaultSchema: "dbo"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "Parent", Name: "parents"},
					{StructName: "Child", Name: "children"},
					{StructName: "Audit", Schema: test.defaultSchema, Name: "audit_entries"},
				},
				Fields: []schemamodel.Field{
					{StructName: "Parent", Name: "id", Type: "INTEGER", Primary: true},
					{
						StructName:     "Child",
						Name:           "parent_id",
						Type:           "INTEGER",
						Foreign:        "parents(id)",
						ForeignKeyName: "shared_fk",
					},
					{
						StructName:     "Audit",
						Name:           "parent_id",
						Type:           "INTEGER",
						Foreign:        "parents(id)",
						ForeignKeyName: "SHARED_FK",
					},
				},
			}

			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `.*foreign-key name ".*" is duplicated in schema ".*" constraint namespace`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestGetOrderedCreateStatements_SQLServerCascadeCycle_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := mutualForeignKeyDatabase()
	database.Fields[1].OnDelete = "CASCADE"
	database.Fields[3].OnDelete = "CASCADE"

	statements, err := builtin.GetOrderedCreateStatements(database, "sqlserver")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Equals, `sqlserver does not allow ON DELETE cycles or multiple cascade paths reaching table "left_nodes": `+
		`a change of "left_nodes" comes back to it through "fk_right_left" then "fk_left_right"`)
	c.Assert(statements, qt.IsNil)
}

// TestGetOrderedCreateStatements_SQLServerCascadeRefusal_FailurePath renders one
// schema many times. Each render gives the same refusal, which names the
// foreign keys from the table where two cascades part.
func TestGetOrderedCreateStatements_SQLServerCascadeRefusal_FailurePath(t *testing.T) {
	// references declares table with one foreign key per referenced table. A
	// name of a key is empty for one the author left unnamed.
	references := func(database *schemamodel.Database, table string, keys ...[2]string) {
		database.Tables = append(database.Tables, schemamodel.Table{StructName: table, Name: table})
		database.Fields = append(database.Fields, schemamodel.Field{StructName: table, Name: "id", Type: "INTEGER", Primary: true})
		for _, key := range keys {
			database.Fields = append(database.Fields, schemamodel.Field{
				StructName: table, Name: key[1] + "_id", Type: "INTEGER", Nullable: true,
				Foreign: key[1] + "(id)", ForeignKeyName: key[0], OnDelete: "CASCADE",
			})
		}
	}
	paths := &schemamodel.Database{}
	references(paths, "a_root")
	references(paths, "b_root", [2]string{"fk_b_a", "a_root"})
	references(paths, "c_left", [2]string{"fk_c_b", "b_root"})
	references(paths, "d_right", [2]string{"fk_d_b", "b_root"})
	references(paths, "e_leaf", [2]string{"fk_e_c", "c_left"}, [2]string{"", "d_right"})
	cycle := &schemamodel.Database{}
	references(cycle, "a_start")
	references(cycle, "b", [2]string{"fk_b_start", "a_start"}, [2]string{"fk_b_d", "d"})
	references(cycle, "c", [2]string{"fk_c_b", "b"})
	references(cycle, "d", [2]string{"fk_d_c", "c"})
	self := &schemamodel.Database{}
	references(self, "node", [2]string{"fk_parent", "node"})
	twice := &schemamodel.Database{}
	references(twice, "a_root")
	references(twice, "b", [2]string{"fk_1", "a_root"})
	twice.Constraints = []schemamodel.Constraint{{
		StructName: "b", Table: "b", Name: "fk_2", Type: "FOREIGN KEY", Columns: []string{"id"},
		ForeignTable: "a_root", ForeignColumn: "id", ForeignColumns: []string{"id"}, OnDelete: "CASCADE",
	}}
	tests := []struct {
		name     string
		database *schemamodel.Database
		want     string
	}{
		{
			name: "two paths below a common start", database: paths,
			want: `reaching table "e_leaf": a change of "b_root" reaches it through "fk_c_b" then "fk_e_c", ` +
				`and through "fk_d_b" then the unnamed key on "e_leaf" (d_right_id)`,
		},
		{
			name: "a cycle below a start outside it", database: cycle,
			want: `reaching table "b": a change of "b" comes back to it through "fk_c_b" then "fk_d_c" then "fk_b_d"`,
		},
		{
			name: "a table that references itself", database: self,
			want: `reaching table "node": a change of "node" comes back to it through "fk_parent"`,
		},
		{
			name: "two keys between two tables", database: twice,
			want: `reaching table "b": a change of "a_root" reaches it through "fk_1", and through "fk_2"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for range 20 {
				c := qt.New(t)

				statements, err := builtin.GetOrderedCreateStatements(test.database, "sqlserver")

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err.Error(), qt.Equals, `sqlserver does not allow ON DELETE cycles or multiple cascade paths `+test.want)
				c.Assert(statements, qt.IsNil)
			}
		})
	}
}

func TestGetOrderedCreateStatements_SQLServerMultipleCascadePaths_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerDiamondCascadeDatabase()

	statements, err := builtin.GetOrderedCreateStatements(database, "sqlserver")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Equals, `sqlserver does not allow ON DELETE cycles or multiple cascade paths reaching table "leaves": `+
		`a change of "roots" reaches it through the unnamed key on "left_nodes" (root_id) then the unnamed key on "leaves" (left_id), `+
		`and through the unnamed key on "right_nodes" (root_id) then the unnamed key on "leaves" (right_id)`)
	c.Assert(statements, qt.IsNil)
}

func mutualForeignKeyDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Left", Name: "left_nodes"},
			{StructName: "Right", Name: "right_nodes"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Left", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Left", Name: "right_id", Type: "INTEGER", Foreign: "right_nodes(id)", ForeignKeyName: "fk_left_right"},
			{StructName: "Right", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Right", Name: "left_id", Type: "INTEGER", Foreign: "left_nodes(id)", ForeignKeyName: "fk_right_left"},
		},
	}
}

func foreignKeyActionDatabase(onDelete, onUpdate string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "Child", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "id", Type: "INTEGER", Primary: true},
			{
				StructName:     "Child",
				Name:           "parent_id",
				Type:           "INTEGER",
				Nullable:       true,
				Foreign:        "parents(id)",
				ForeignKeyName: "fk_children_parents",
				OnDelete:       onDelete,
				OnUpdate:       onUpdate,
			},
		},
	}
}

func indexedForeignKeyDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "Child", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "tenant_id", Type: "INTEGER"},
			{StructName: "Parent", Name: "code", Type: "INTEGER"},
			{StructName: "Child", Name: "tenant_id", Type: "INTEGER"},
			{StructName: "Child", Name: "parent_code", Type: "INTEGER"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "Parent", Name: "idx_parents_tenant_code", Fields: []string{"tenant_id", "code"}},
			{StructName: "Child", Name: "idx_children_tenant_parent_code", Fields: []string{"tenant_id", "parent_code"}},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:     "Child",
			Name:           "fk_children_parents",
			Type:           "FOREIGN KEY",
			Columns:        []string{"tenant_id", "parent_code"},
			ForeignTable:   "parents",
			ForeignColumns: []string{"tenant_id", "code"},
		}},
	}
}

func foreignKeyAlterNode(onDelete, onUpdate string) *ast.AlterTableNode {
	return &ast.AlterTableNode{
		Name: "children",
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{
			Constraint: ast.NewForeignKeyConstraint(
				"fk_children_parents",
				[]string{"parent_id"},
				&ast.ForeignKeyRef{
					Table:    "parents",
					Column:   "id",
					OnDelete: onDelete,
					OnUpdate: onUpdate,
				},
			),
		}},
	}
}

func sqlServerDiamondCascadeDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Root", Name: "roots"},
			{StructName: "Left", Name: "left_nodes"},
			{StructName: "Right", Name: "right_nodes"},
			{StructName: "Leaf", Name: "leaves"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Root", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Left", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Left", Name: "root_id", Type: "INTEGER", Foreign: "roots(id)", OnDelete: "CASCADE"},
			{StructName: "Right", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Right", Name: "root_id", Type: "INTEGER", Foreign: "roots(id)", OnDelete: "CASCADE"},
			{StructName: "Leaf", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Leaf", Name: "left_id", Type: "INTEGER", Foreign: "left_nodes(id)", OnDelete: "CASCADE"},
			{StructName: "Leaf", Name: "right_id", Type: "INTEGER", Foreign: "right_nodes(id)", OnDelete: "CASCADE"},
		},
	}
}

func duplicateForeignKeyNameDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "FirstChild", Name: "first_children"},
			{StructName: "SecondChild", Name: "second_children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "FirstChild", Name: "parent_id", Type: "INTEGER", Foreign: "parents(id)", ForeignKeyName: "fk_shared_parent"},
			{StructName: "SecondChild", Name: "parent_id", Type: "INTEGER", Foreign: "parents(id)", ForeignKeyName: "fk_shared_parent"},
		},
	}
}

func simpleForeignKeyDatabase(parentType, childType string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "Child", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "id", Type: parentType, Primary: true},
			{StructName: "Child", Name: "parent_id", Type: childType, Foreign: "parents(id)"},
		},
	}
}

func alterConstraintName(statement string) string {
	_, suffix, _ := strings.Cut(statement, "ADD CONSTRAINT ")
	name, _, _ := strings.Cut(suffix, " ")
	return name
}

// mysqlParserFacets declares a FULLTEXT parser as the MySQL owner's index
// option, or nothing for an empty parser.
func mysqlParserFacets(parser string) schemaext.Facets {
	if parser == "" {
		return schemaext.Facets{}
	}
	return must.Must(schemaext.NewFacets(&mysqlschema.DesiredIndex{Parser: parser}))
}

func TestSetNullCheckedAtWriteTime(t *testing.T) {
	for _, dialect := range []string{"postgres", "sqlite"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			database := foreignKeyActionDatabase("SET NULL", "SET NULL")
			database.Fields[1].Nullable = false
			statements, err := builtin.GetOrderedCreateStatements(database, dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, " "), qt.Contains, "ON DELETE SET NULL")
			c.Assert(strings.Join(statements, " "), qt.Contains, "ON UPDATE SET NULL")
		})
	}
}
