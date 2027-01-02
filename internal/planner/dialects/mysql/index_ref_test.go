package mysql_test

import (
	"context"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/planner/dialects/mysql"
)

type mysqlFamilyPlannerCase struct {
	name    string
	planner *mysql.Planner
}

func mysqlFamilyPlannerCases() []mysqlFamilyPlannerCase {
	return []mysqlFamilyPlannerCase{
		{name: "mysql", planner: mysql.New()},
		{name: "mariadb", planner: mysql.NewWithCapabilities(capability.MariaDB1011())},
	}
}

func TestPlanner_IndexRefs_MySQLFamilyRoutesDuplicateAdditions(t *testing.T) {
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexChanges{
			{Index: schemamodel.Index{Name: "idx_shared", TableName: "orders", Fields: []string{"reference"}}, TableName: "orders"},
			{Index: schemamodel.Index{Name: "idx_shared", TableName: "users", Fields: []string{"email"}}, TableName: "users"},
		},
	}
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{Name: "idx_shared", TableName: "users", Fields: []string{"email"}},
		{Name: "idx_shared", TableName: "orders", Fields: []string{"reference"}},
	}}

	for _, test := range mysqlFamilyPlannerCases() {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := test.planner.GenerateMigrationAST(
				context.Background(), builtintest.Runtime(),
				withDeclaredObjects(diff, desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(nodes, qt.HasLen, 2)
			ordersIndex, ok := nodes[0].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(ordersIndex.Name, qt.Equals, "idx_shared")
			c.Assert(ordersIndex.Table, qt.Equals, "orders")
			c.Assert(ordersIndex.Columns, qt.DeepEquals, []string{"reference"})
			usersIndex, ok := nodes[1].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(usersIndex.Name, qt.Equals, "idx_shared")
			c.Assert(usersIndex.Table, qt.Equals, "users")
			c.Assert(usersIndex.Columns, qt.DeepEquals, []string{"email"})
		})
	}
}

func TestPlanner_IndexRefs_MySQLFamilyRoutesDuplicateRemovals(t *testing.T) {
	diff := &difftypes.SchemaDiff{
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_shared", TableName: "orders"},
			{Name: "idx_shared", TableName: "users"},
		},
	}

	for _, test := range mysqlFamilyPlannerCases() {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := test.planner.GenerateMigrationAST(
				context.Background(), builtintest.Runtime(),
				diff,
			)
			c.Assert(err, qt.IsNil)

			c.Assert(nodes, qt.HasLen, 2)
			ordersDrop, ok := nodes[0].(*ast.DropIndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(ordersDrop.Name, qt.Equals, "idx_shared")
			c.Assert(ordersDrop.Table, qt.Equals, "orders")
			usersDrop, ok := nodes[1].(*ast.DropIndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(usersDrop.Name, qt.Equals, "idx_shared")
			c.Assert(usersDrop.Table, qt.Equals, "users")
		})
	}
}

func TestPlanner_IndexRefs_MySQLFamilyReplacesOnlyExactRef(t *testing.T) {
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{Name: "idx_shared", TableName: "users", Fields: []string{"email"}},
	}}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "idx_shared", TableName: "users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_shared", TableName: "users"},
			{Name: "idx_shared", TableName: "orders"},
		},
	}

	for _, test := range mysqlFamilyPlannerCases() {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := test.planner.GenerateMigrationAST(
				context.Background(), builtintest.Runtime(),
				withDeclaredObjects(diff, desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(nodes, qt.HasLen, 2)
			table, replacement := replacedIndex(c, nodes[0])
			c.Assert(table, qt.Equals, "users")
			c.Assert(replacement.Table, qt.Equals, "users")
			otherDrop, ok := nodes[1].(*ast.DropIndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(otherDrop.Table, qt.Equals, "orders")
		})
	}
}

func TestPlanner_IndexRefs_MySQLFamilyPreservesReplacementAddition(t *testing.T) {
	desired := &schemamodel.Database{
		Indexes: []schemamodel.Index{
			{Name: "idx_email", TableName: "users", Fields: []string{"email"}},
		},
	}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "idx_email", TableName: "users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_email", TableName: "users"},
		},
	}

	for _, test := range mysqlFamilyPlannerCases() {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := test.planner.GenerateMigrationAST(
				context.Background(), builtintest.Runtime(),
				withDeclaredObjects(diff, desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(nodes, qt.HasLen, 1)
			table, replacement := replacedIndex(c, nodes[0])
			c.Assert(table, qt.Equals, "users")
			c.Assert(replacement.Name, qt.Equals, "idx_email")
			c.Assert(replacement.Table, qt.Equals, "users")
		})
	}
}

func TestPlanner_IndexRefs_MySQLFamilyCaseInsensitiveReplacementDropsFirst(t *testing.T) {
	desired := &schemamodel.Database{
		Indexes: []schemamodel.Index{
			{Name: "IDX_Email", TableName: "users", Fields: []string{"email"}},
		},
	}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "IDX_Email", TableName: "users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_email", TableName: "users"},
		},
	}

	for _, test := range mysqlFamilyPlannerCases() {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := test.planner.GenerateMigrationAST(
				context.Background(), builtintest.Runtime(),
				withDeclaredObjects(diff, desired),
			)
			c.Assert(err, qt.IsNil)
			c.Assert(nodes, qt.HasLen, 1)

			// MySQL and MariaDB compare index names without case, so the
			// statement's DROP INDEX `IDX_Email` drops idx_email.
			table, replacement := replacedIndex(c, nodes[0])
			c.Assert(table, qt.Equals, "users")
			c.Assert(replacement.Name, qt.Equals, "IDX_Email")
			c.Assert(replacement.Table, qt.Equals, "users")
		})
	}
}

func TestPlanner_IndexRefs_SQLServerSharedPlannerRoutesDuplicateAdditions(t *testing.T) {
	c := qt.New(t)
	semantics := sqlServerIndexSemantics(
		"SQL_Latin1_General_CP1_CI_AS",
		[]string{"audit"},
		[]string{"dbo"},
		[]string{"records"},
		[]string{"idx_shared"},
	)
	diff := &difftypes.SchemaDiff{
		IdentifierSemantics: &semantics,
		IndexesAdded: difftypes.IndexChanges{
			{Index: schemamodel.Index{Name: "idx_shared", TableName: "audit.records", Fields: []string{"recorded_at"}}, TableName: "audit.records"},
			{Index: schemamodel.Index{Name: "idx_shared", TableName: "dbo.records", Fields: []string{"external_id"}}, TableName: "dbo.records"},
		},
	}
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{Name: "idx_shared", TableName: "dbo.records", Fields: []string{"external_id"}},
		{Name: "idx_shared", TableName: "audit.records", Fields: []string{"recorded_at"}},
	}}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)
	c.Assert(err, qt.IsNil)

	c.Assert(nodes, qt.HasLen, 2)
	auditIndex, ok := nodes[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(auditIndex.Table, qt.Equals, "audit.records")
	c.Assert(auditIndex.Columns, qt.DeepEquals, []string{"recorded_at"})
	dboIndex, ok := nodes[1].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(dboIndex.Table, qt.Equals, "dbo.records")
	c.Assert(dboIndex.Columns, qt.DeepEquals, []string{"external_id"})
}

func TestPlanner_IndexRefs_SQLServerPreservesIndexPartDirection(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{
			Name:      "idx_users_lookup",
			TableName: "dbo.users",
			Fields:    []string{"email", "status"},
			Parts: []schemamodel.IndexPart{
				{Name: "email", Desc: true},
				{Name: "status"},
			},
		},
	}}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "idx_users_lookup", TableName: "dbo.users"}),
	}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)

	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 1)
	index, ok := nodes[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(index.EffectiveParts(), qt.DeepEquals, []ast.IndexPart{
		{Name: "email", Desc: true},
		{Name: "status"},
	})
}

func TestPlanner_IndexRefs_SQLServerPreservesFilteredIndexPredicate(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{
			Name:      "idx_active_users",
			TableName: "dbo.users",
			Fields:    []string{"status"},
			Condition: "[status] = 2",
		},
	}}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "idx_active_users", TableName: "dbo.users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_active_users", TableName: "dbo.users"},
		},
	}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)

	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)
	drop, ok := nodes[0].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(drop.Name, qt.Equals, "idx_active_users")
	create, ok := nodes[1].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(create.Condition, qt.Equals, "[status] = 2")
}

func TestPlanner_IndexRefs_SQLServerUnknownCollationOrdersPotentialReplacementSafely(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Indexes: []schemamodel.Index{
			{Name: "IDX_Email", TableName: "dbo.users", Fields: []string{"email"}},
		},
	}
	diff := &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "IDX_Email", TableName: "dbo.users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_email", TableName: "dbo.users"},
		},
	}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)

	drop, ok := nodes[0].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(drop.Name, qt.Equals, "idx_email")
	create, ok := nodes[1].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(create.Name, qt.Equals, "IDX_Email")
}

func TestPlanner_IndexRefs_SQLServerCaseInsensitiveReplacementDropsFirst(t *testing.T) {
	c := qt.New(t)
	semantics := sqlServerIndexSemantics(
		"SQL_Latin1_General_CP1_CI_AS",
		[]string{"dbo"},
		[]string{"users"},
		[]string{"idx_email", "IDX_Email"},
	)
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{Name: "IDX_Email", TableName: "dbo.users", Fields: []string{"email"}},
	}}
	diff := &difftypes.SchemaDiff{
		IdentifierSemantics: &semantics,
		IndexesAdded:        difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "IDX_Email", TableName: "dbo.users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_email", TableName: "dbo.users"},
		},
	}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)

	drop, ok := nodes[0].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(drop.Name, qt.Equals, "idx_email")
	create, ok := nodes[1].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(create.Name, qt.Equals, "IDX_Email")
}

func TestPlanner_IndexRefs_SQLServerCaseSensitiveVariantsRemainIndependent(t *testing.T) {
	c := qt.New(t)
	semantics := sqlServerIndexSemantics(
		"SQL_Latin1_General_CP1_CS_AS",
		[]string{"dbo"},
		[]string{"users"},
		[]string{"idx_email"},
		[]string{"IDX_Email"},
	)
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{
		{Name: "IDX_Email", TableName: "dbo.users", Fields: []string{"email"}},
	}}
	diff := &difftypes.SchemaDiff{
		IdentifierSemantics: &semantics,
		IndexesAdded:        difftypes.IndexAdditionsFor(desired, difftypes.IndexRef{Name: "IDX_Email", TableName: "dbo.users"}),
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_email", TableName: "dbo.users"},
		},
	}

	nodes, err := mysql.NewForDialect(platform.SQLServer, capability.SQLServer2022()).
		GenerateMigrationAST(
			context.Background(), builtintest.Runtime(),
			withDeclaredObjects(diff, desired),
		)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)

	create, ok := nodes[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(create.Name, qt.Equals, "IDX_Email")
	drop, ok := nodes[1].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(drop.Name, qt.Equals, "idx_email")
}

func sqlServerIndexSemantics(
	collation string,
	groups ...[]string,
) identifier.Semantics {
	resolved := make([]identifier.ResolvedName, 0)
	for _, group := range groups {
		key := slices.Min(group)
		for _, name := range group {
			resolved = append(resolved, identifier.ResolvedName{
				Name: name,
				Key:  key,
			})
		}
	}
	return identifier.ForSQLServerCatalog(collation).WithResolvedNames(resolved)
}

// replacedIndex reads a node the planner built to rebuild an index under its
// own name, `ALTER TABLE t DROP INDEX k, ADD INDEX k (...)`, and answers the
// table and the index added.
func replacedIndex(c *qt.C, node ast.Node) (string, *ast.IndexNode) {
	c.Helper()
	alter, ok := node.(*ast.AlterTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("node: %T", node))
	c.Assert(alter.Operations, qt.HasLen, 1)
	replace, ok := alter.Operations[0].(*ast.ReplaceIndexOperation)
	c.Assert(ok, qt.IsTrue, qt.Commentf("operation: %T", alter.Operations[0]))
	return alter.Name, replace.Index
}

// TestPlanner_IndexRefs_ReplacesAnIndexInTwoStatementsOnTiDB rebuilds an index
// under its own name on a server that refuses the drop and the addition in one
// ALTER TABLE.
func TestPlanner_IndexRefs_ReplacesAnIndexInTwoStatementsOnTiDB(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Indexes: []schemamodel.Index{{Name: "idx_email", TableName: "users", Fields: []string{"email", "name"}}}}
	ref := difftypes.IndexRef{Name: "idx_email", TableName: "users"}
	diff := &difftypes.SchemaDiff{IndexesAdded: difftypes.IndexAdditionsFor(desired, ref), IndexesRemoved: []difftypes.IndexRef{ref}}

	nodes, err := mysql.NewWithCapabilities(capability.TiDB75()).GenerateMigrationAST(
		context.Background(), builtintest.Runtime(), withDeclaredObjects(diff, desired))

	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 2)
	dropped, ok := nodes[0].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(dropped.Name, qt.Equals, "idx_email")
	created, ok := nodes[1].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(created.Columns, qt.DeepEquals, []string{"email", "name"})
}
