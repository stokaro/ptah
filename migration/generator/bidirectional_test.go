package generator_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
)

func TestPlanBidirectionalSchemaDiff_MySQLForeignKeyBackingIndexes(t *testing.T) {
	tests := []struct {
		name       string
		prior      []catalog.Index
		wantRemove []difftypes.IndexRef
	}{
		{
			name: "new backing indexes are removed with table-qualified identity",
			wantRemove: []difftypes.IndexRef{
				{Name: "fk_tenant", TableName: "a.b"},
				{Name: "fk_tenant", TableName: "orders"},
			},
		},
		{
			name: "pre-existing same-named index is preserved",
			prior: []catalog.Index{
				{Name: "fk_tenant", TableName: "orders", Columns: []string{"tenant_id"}},
				// This dotted identity must not collide with (table=a.b, name=fk_tenant).
				{Name: "b.fk_tenant", TableName: "a", Columns: []string{"tenant_id"}},
			},
			wantRemove: []difftypes.IndexRef{{Name: "fk_tenant", TableName: "a.b"}},
		},
		{
			name: "pre-existing differently named covering prefix is preserved",
			prior: []catalog.Index{
				{
					Name: "idx_tenant", TableName: "orders",
					Columns: []string{"tenant_id", "created_at"},
				},
			},
			wantRemove: []difftypes.IndexRef{{Name: "fk_tenant", TableName: "a.b"}},
		},
		{
			name: "a column-prefix index cannot cover the key",
			prior: []catalog.Index{{Name: "idx_tenant", TableName: "orders", Columns: []string{"tenant_id"},
				Parts: []catalog.IndexPart{{Name: "tenant_id", Prefix: "5"}}}},
			wantRemove: []difftypes.IndexRef{{Name: "fk_tenant", TableName: "a.b"}, {Name: "fk_tenant", TableName: "orders"}},
		},
		{
			name: "a descending part cannot cover the key on MySQL",
			prior: []catalog.Index{{Name: "idx_tenant", TableName: "orders", Columns: []string{"tenant_id"},
				Parts: []catalog.IndexPart{{Name: "tenant_id", Desc: true}}}},
			wantRemove: []difftypes.IndexRef{{Name: "fk_tenant", TableName: "a.b"}, {Name: "fk_tenant", TableName: "orders"}},
		},
		{
			name:       "a full-text index cannot cover the key",
			prior:      []catalog.Index{{Name: "idx_tenant", TableName: "orders", Method: "FULLTEXT", Columns: []string{"tenant_id"}}},
			wantRemove: []difftypes.IndexRef{{Name: "fk_tenant", TableName: "a.b"}, {Name: "fk_tenant", TableName: "orders"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				ConstraintsAdded: []difftypes.ConstraintAdditionInfo{
					{
						Name: "fk_tenant", TableName: "orders", Type: "FOREIGN KEY",
						Columns: []string{"tenant_id"}, ForeignTable: "tenants", ForeignColumns: []string{"id"},
					},
					{
						Name: "fk_tenant", TableName: "a.b", Type: "FOREIGN KEY",
						Columns: []string{"tenant_id"}, ForeignTable: "tenants", ForeignColumns: []string{"id"},
					},
				},
			}
			current := &catalog.Database{Indexes: tt.prior}

			plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
				generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
					DesiredSchema: &schemamodel.Database{},
					CurrentSchema: current,
					Dialect:       platform.MySQL,
					Capabilities:  capability.MySQL84(),
					Policy: generator.BidirectionalPlanPolicy{
						Create: generator.ConcurrentIndexDisabled,
						Drop:   generator.ConcurrentIndexDisabled,
					},
				})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.DeepEquals, tt.wantRemove)
			c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_MySQLSameRunCoveringIndexPreventsBackingIndex(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		ConstraintsAdded: []difftypes.ConstraintAdditionInfo{{
			Name: "fk_parent", TableName: "children", Type: "FOREIGN KEY",
			Columns: []string{"parent_id"}, ForeignTable: "parents", ForeignColumns: []string{"id"},
		}},
	}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "Child", Name: "idx_parent", Fields: []string{"parent_id", "created_at"},
	}, TableName: "children"}})
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Indexes: []schemamodel.Index{{
			StructName: "Child", Name: "idx_parent", Fields: []string{"parent_id", "created_at"},
		}},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: &catalog.Database{},
			Dialect:       platform.MySQL,
			Capabilities:  capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.DeepEquals, []difftypes.IndexRef{{
		Name: "idx_parent", TableName: "children",
	}})
}

func TestPlanBidirectionalSchemaDiff_MySQLRefusesSameNamedNonCoveringIndex(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "FK_PARENT", TableName: "children", Columns: []string{"other_id"},
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(plan, qt.IsNil)
	c.Assert(err, qt.ErrorMatches,
		`cannot add foreign key "fk_parent" on table "children" for dialect "mysql": `+
			`existing same-named index does not cover the foreign-key columns, `+
			`so the server cannot create the required backing index`)
}

func TestPlanBidirectionalSchemaDiff_MySQLRefusesRemovalOfOnlyCoveringIndex(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		ConstraintsAdded: []difftypes.ConstraintAdditionInfo{{
			Name: "fk_parent", TableName: "children", Type: "FOREIGN KEY",
			Columns: []string{"parent_id"}, ForeignTable: "parents", ForeignColumns: []string{"id"},
		}},
	}
	diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "idx_parent", TableName: "children"}})

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "idx_parent", TableName: "children", Columns: []string{"parent_id"},
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(plan, qt.IsNil)
	c.Assert(err, qt.ErrorMatches,
		`cannot add foreign key "fk_parent" on table "children" for dialect "mysql": every covering index is removed later in the forward plan`)
}

func TestPlanBidirectionalSchemaDiff_MySQLConstraintAdditionCoversForeignKey(t *testing.T) {
	tests := []struct {
		name           string
		constraintName string
		constraintType string
	}{
		{name: "unique", constraintName: "uq_parent", constraintType: "UNIQUE"},
		{name: "primary key", constraintName: "PRIMARY", constraintType: "PRIMARY KEY"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := singleMySQLForeignKeyDiff("children")
			diff.ConstraintsAdded = append(difftypes.ConstraintAdditions{{Name: test.constraintName}}, diff.ConstraintsAdded...)
			diff.ConstraintsAdded = append([]difftypes.ConstraintAdditionInfo{{
				Name: test.constraintName, TableName: "children", Type: test.constraintType,
				Columns: []string{"parent_id"},
			}}, diff.ConstraintsAdded...)

			plan, err := planMySQLBidirectional(diff, &schemamodel.Database{}, &catalog.Database{})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Not(qt.Contains), difftypes.IndexRef{
				Name: "fk_parent", TableName: "children",
			})
		})
	}
}

func TestPlanBidirectionalSchemaDiff_MySQLCompositeAddedColumnBackingCleanupOrder(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "children", ColumnsAdded: difftypes.ColumnChanges{{StructName: "Child", Name: "tenant_id", Type: "BIGINT"}},
		}},
		ConstraintsAdded: []difftypes.ConstraintAdditionInfo{{
			Name: "fk_parent", TableName: "children", Type: "FOREIGN KEY",
			Columns:        []string{"parent_id", "tenant_id"},
			ForeignTable:   "parents",
			ForeignColumns: []string{"id", "tenant_id"},
		}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Fields: []schemamodel.Field{
			{StructName: "Child", Name: "parent_id", Type: "BIGINT"},
			{StructName: "Child", Name: "tenant_id", Type: "BIGINT"},
		},
	}

	plan, err := planMySQLBidirectional(diff, desired, &catalog.Database{})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Contains, difftypes.IndexRef{
		Name: "fk_parent", TableName: "children",
	})
	dropForeignKey, dropColumn, dropIndex := mysqlReverseMutationPositions(
		plan.Reverse.Nodes,
		"children",
		"fk_parent",
		"tenant_id",
	)
	c.Assert(dropForeignKey >= 0, qt.IsTrue)
	c.Assert(dropColumn >= 0, qt.IsTrue)
	c.Assert(dropIndex >= 0, qt.IsTrue)
	c.Assert(dropForeignKey < dropIndex, qt.IsTrue)
	c.Assert(dropIndex < dropColumn, qt.IsTrue)
}

func TestPlanBidirectionalSchemaDiff_MySQLReferencedAddedColumnDropsForeignKeyFirst(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "parents", ColumnsAdded: difftypes.ColumnChanges{{StructName: "Parent", Name: "code", Type: "VARCHAR(36)", Unique: true}},
		}},
		ConstraintsAdded: []difftypes.ConstraintAdditionInfo{{
			Name: "fk_parent_code", TableName: "children", Type: "FOREIGN KEY",
			Columns:        []string{"parent_code"},
			ForeignTable:   "parents",
			ForeignColumns: []string{"code"},
		}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parents"},
			{StructName: "Child", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "code", Type: "VARCHAR(36)", Unique: true},
			{StructName: "Child", Name: "parent_code", Type: "VARCHAR(36)"},
		},
	}
	current := &catalog.Database{Indexes: []catalog.Index{{
		Name: "idx_parent_code", TableName: "children", Columns: []string{"parent_code"},
	}}}

	plan, err := planMySQLBidirectional(diff, desired, current)

	c.Assert(err, qt.IsNil)
	dropForeignKey, dropColumn := mysqlReverseForeignKeyAndColumnPositions(
		plan.Reverse.Nodes,
		"children",
		"fk_parent_code",
		"parents",
		"code",
	)
	c.Assert(dropForeignKey >= 0, qt.IsTrue)
	c.Assert(dropColumn >= 0, qt.IsTrue)
	c.Assert(dropForeignKey < dropColumn, qt.IsTrue)
}

func TestPlanBidirectionalSchemaDiff_MySQLConstraintRemovalCannotStrandForeignKey(t *testing.T) {
	tests := []struct {
		name           string
		constraintName string
		constraintType string
	}{
		{name: "unique", constraintName: "uq_parent", constraintType: "UNIQUE"},
		{name: "primary key", constraintName: "PRIMARY", constraintType: "PRIMARY KEY"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := singleMySQLForeignKeyDiff("children")
			diff.ConstraintsRemoved = difftypes.ConstraintRemovals{{Name: test.constraintName}}
			diff.ConstraintsRemoved = []difftypes.ConstraintRemovalInfo{{
				Name: test.constraintName, TableName: "children", Type: test.constraintType,
			}}
			current := &catalog.Database{Constraints: []catalog.Constraint{{
				Name: test.constraintName, TableName: "children", Type: test.constraintType,
				ColumnNames: []string{"parent_id"},
			}}}

			plan, err := planMySQLBidirectional(diff, &schemamodel.Database{}, current)

			c.Assert(plan, qt.IsNil)
			c.Assert(err, qt.ErrorMatches,
				`cannot add foreign key "fk_parent" on table "children" for dialect "mysql": every covering index is removed later in the forward plan`)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_MySQLUniqueReplacementStopsCoveringForeignKey(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")
	diff.ConstraintsAdded = append(difftypes.ConstraintAdditions{{Name: "uq_parent"}}, diff.ConstraintsAdded...)
	diff.ConstraintsRemoved = difftypes.ConstraintRemovals{{Name: "uq_parent"}}
	diff.ConstraintsAdded = append([]difftypes.ConstraintAdditionInfo{{
		Name: "uq_parent", TableName: "children", Type: "UNIQUE", Columns: []string{"other_id"},
	}}, diff.ConstraintsAdded...)
	diff.ConstraintsRemoved = []difftypes.ConstraintRemovalInfo{{
		Name: "uq_parent", TableName: "children", Type: "UNIQUE",
	}}
	current := &catalog.Database{Constraints: []catalog.Constraint{{
		Name: "uq_parent", TableName: "children", Type: "UNIQUE", ColumnNames: []string{"parent_id"},
	}}}

	plan, err := planMySQLBidirectional(diff, &schemamodel.Database{}, current)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Contains, difftypes.IndexRef{
		Name: "fk_parent", TableName: "children",
	})
}

func TestPlanBidirectionalSchemaDiff_MySQLNewTableInlineKeyAvoidsPhantomCleanup(t *testing.T) {
	tests := []struct {
		name    string
		primary bool
		unique  bool
	}{
		{name: "primary key", primary: true},
		{name: "unique", unique: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "Parent", Name: "parents"},
					{StructName: "Child", Name: "children"},
				},
				Fields: []schemamodel.Field{
					{StructName: "Parent", Name: "id", Type: "BIGINT", Primary: true},
					{
						StructName: "Child", Name: "parent_id", Type: "BIGINT",
						Primary: test.primary, Unique: test.unique,
						Foreign: "parents(id)", ForeignKeyName: "fk_parent",
					},
				},
			}
			// After the schema exists: a creation carries what CREATE TABLE
			// renders from (stokaro/ptah#2315).
			diff.TablesAdded = difftypes.TableCreationsFor(desired, identifier.ForDialect("mysql"), "children")

			plan, err := planMySQLBidirectional(diff, desired, &catalog.Database{})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Not(qt.Contains), difftypes.IndexRef{
				Name: "fk_parent", TableName: "children",
			})
		})
	}
}

func TestPlanBidirectionalSchemaDiff_MySQLAddedColumnInlineKeyAvoidsPhantomCleanup(t *testing.T) {
	tests := []struct {
		name    string
		primary bool
		unique  bool
	}{
		{name: "primary key", primary: true},
		{name: "unique", unique: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
				TableName: "children", ColumnsAdded: difftypes.ColumnChanges{{Name: "parent_id"}},
			}}}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "Parent", Name: "parents"},
					{StructName: "Child", Name: "children"},
				},
				Fields: []schemamodel.Field{
					{StructName: "Parent", Name: "id", Type: "BIGINT", Primary: true},
					{
						StructName: "Child", Name: "parent_id", Type: "BIGINT",
						Primary: test.primary, Unique: test.unique,
						Foreign: "parents(id)", ForeignKeyName: "fk_parent",
					},
				},
			}

			plan, err := planMySQLBidirectional(diff, desired, &catalog.Database{})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Not(qt.Contains), difftypes.IndexRef{
				Name: "fk_parent", TableName: "children",
			})
			dropForeignKey, dropColumn, _ := mysqlReverseMutationPositions(
				plan.Reverse.Nodes,
				"children",
				"fk_parent",
				"parent_id",
			)
			c.Assert(dropForeignKey >= 0, qt.IsTrue)
			c.Assert(dropColumn >= 0, qt.IsTrue)
			c.Assert(dropForeignKey < dropColumn, qt.IsTrue)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_MySQLModifyColumnUniqueCoversForeignKey(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")
	diff.TablesModified = []difftypes.TableDiff{{
		TableName: "children",
		ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "parent_id",
			Desired:    schemamodel.Field{StructName: "Child", Name: "parent_id", Type: "BIGINT", Unique: true},
			Changes:    map[string]string{"unique": "false -> true"},
		}},
	}}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Fields: []schemamodel.Field{{
			StructName: "Child", Name: "parent_id", Type: "BIGINT", Unique: true,
		}},
	}

	plan, err := planMySQLBidirectional(diff, desired, &catalog.Database{})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Not(qt.Contains), difftypes.IndexRef{
		Name: "fk_parent", TableName: "children",
	})
}

func TestPlanBidirectionalSchemaDiff_MySQLReplacementCoverSurvivesCaseEquivalentRemoval(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{Name: "IDX_PARENT", Fields: []string{"parent_id"}}, TableName: "children"}})
	diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "idx_parent", TableName: "children"}})
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Indexes: []schemamodel.Index{{
			StructName: "Child", Name: "Idx_Parent", Fields: []string{"parent_id"},
		}},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "idx_parent", TableName: "children", Columns: []string{"other_id"},
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Not(qt.Contains), difftypes.IndexRef{
		Name: "fk_parent", TableName: "children",
	})
}

func TestPlanBidirectionalSchemaDiff_MySQLReplacementDropsOldCoverBeforeForeignKey(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "Child", Name: "idx_parent", Fields: []string{"other_id"},
	}, TableName: "children"}})
	diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "idx_parent", TableName: "children"}})
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Child", Name: "children"}},
		Indexes: []schemamodel.Index{{
			StructName: "Child", Name: "idx_parent", Fields: []string{"other_id"},
		}},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "idx_parent", TableName: "children", Columns: []string{"parent_id"},
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.Contains, difftypes.IndexRef{
		Name: "fk_parent", TableName: "children",
	})
}

func TestPlanBidirectionalSchemaDiff_MySQLDefaultSchemaMatchesUnqualifiedCatalogIndex(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("app.children")
	semantics := identifier.ForDialect(platform.MySQL)
	semantics.DefaultSchema = "app"
	diff.IdentifierSemantics = &semantics

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "idx_parent", TableName: "children", Columns: []string{"parent_id"},
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.HasLen, 0)
}

func TestPlanBidirectionalSchemaDiff_MySQLIncompleteKeyPositionRefusesAmbiguousCleanup(t *testing.T) {
	c := qt.New(t)
	diff := singleMySQLForeignKeyDiff("children")

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
				Name: "idx_parent_expr", TableName: "children", Columns: []string{"parent_id"},
				KeyPartsIncomplete: true,
			}}},
			Dialect:      platform.MySQL,
			Capabilities: capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(plan, qt.IsNil)
	c.Assert(err, qt.ErrorMatches,
		`cannot determine whether incomplete index "idx_parent_expr" on table "children" covers foreign key "fk_parent" for dialect "mysql"; refusing to plan backing-index cleanup`)
}

func TestPlanBidirectionalSchemaDiff_MySQLStructuredFunctionalKeyPositions(t *testing.T) {
	tests := []struct {
		name         string
		parts        []catalog.IndexPart
		wantRemovals []difftypes.IndexRef
	}{
		{
			name: "foreign key column before expression covers",
			parts: []catalog.IndexPart{
				{Name: "parent_id"},
				{Expr: "(other_id + 1)"},
			},
		},
		{
			name: "expression before foreign key column does not cover",
			parts: []catalog.IndexPart{
				{Expr: "(other_id + 1)"},
				{Name: "parent_id"},
			},
			wantRemovals: []difftypes.IndexRef{{Name: "fk_parent", TableName: "children"}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
				generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: singleMySQLForeignKeyDiff("children"),
					DesiredSchema: &schemamodel.Database{},
					CurrentSchema: &catalog.Database{Indexes: []catalog.Index{{
						Name: "idx_parent_expr", TableName: "children", Parts: test.parts,
						KeyPartsIncomplete: true,
					}}},
					Dialect:      platform.MySQL,
					Capabilities: capability.MySQL84(),
					Policy: generator.BidirectionalPlanPolicy{
						Create: generator.ConcurrentIndexDisabled,
						Drop:   generator.ConcurrentIndexDisabled,
					},
				})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.IndexRemovals(), qt.DeepEquals, test.wantRemovals)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_SwapsExactConcurrentIndexRefs(t *testing.T) {
	c := qt.New(t)
	refs := []difftypes.IndexRef{
		{Name: "idx_shared", TableName: "app.orders"},
		{Name: "idx_shared", TableName: "audit.users"},
	}
	desired := concurrentIndexSchema()
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexAdditionsFor(desired, refs...))
	current := &catalog.Database{Tables: []catalog.Table{
		{Name: "orders", Schema: "app", Type: "BASE TABLE"},
		{Name: "users", Schema: "audit", Type: "BASE TABLE"},
	}}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: current,
			Dialect:       platform.Postgres,
			Capabilities:  capability.Postgres17(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexAll,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Forward.ConcurrentIndexRefs, qt.DeepEquals, refs)
	c.Assert(plan.Forward.ConcurrentIndexDropRefs, qt.HasLen, 0)
	c.Assert(plan.Reverse.ConcurrentIndexRefs, qt.HasLen, 0)
	c.Assert(plan.Reverse.ConcurrentIndexDropRefs, qt.DeepEquals, refs)
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsTrue)
}

func TestPlanBidirectionalSchemaDiff_SwapsExactConcurrentIndexDropRefs(t *testing.T) {
	c := qt.New(t)
	refs := []difftypes.IndexRef{
		{Name: "idx_shared", TableName: "app.orders"},
		{Name: "idx_shared", TableName: "audit.users"},
	}
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexRemovals(refs)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "orders", Schema: "app", Type: "BASE TABLE"},
			{Name: "users", Schema: "audit", Type: "BASE TABLE"},
		},
		Indexes: []catalog.Index{
			{Name: "idx_shared", TableName: "orders", Schema: "app", Columns: []string{"reference"}},
			{Name: "idx_shared", TableName: "users", Schema: "audit", Columns: []string{"reference"}},
		},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: current,
			Dialect:       platform.Postgres,
			Capabilities:  capability.Postgres17(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexAll,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Forward.ConcurrentIndexRefs, qt.HasLen, 0)
	c.Assert(plan.Forward.ConcurrentIndexDropRefs, qt.DeepEquals, refs)
	c.Assert(plan.Reverse.ConcurrentIndexRefs, qt.DeepEquals, refs)
	c.Assert(plan.Reverse.ConcurrentIndexDropRefs, qt.HasLen, 0)
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsTrue)
}

func TestPlanBidirectionalSchemaDiff_ConcurrentCreateUsesBlockingRollbackWithoutDropCapability(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "User", Name: "idx_users_reference", Fields: []string{"reference"},
	}, TableName: "users"}})
	caps := capability.Postgres17().With(capability.DropIndexConcurrently, false)

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: singleConcurrentIndexSchema(),
			CurrentSchema: &catalog.Database{Tables: []catalog.Table{{
				Name: "users", Type: "BASE TABLE",
			}}},
			Dialect:      platform.Postgres,
			Capabilities: caps,
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexAll,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	up, renderErr := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Forward.Nodes...)
	c.Assert(renderErr, qt.IsNil)
	down, renderErr := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Reverse.Nodes...)
	c.Assert(renderErr, qt.IsNil)
	c.Assert(up, qt.Equals, "CREATE INDEX CONCURRENTLY IF NOT EXISTS \"idx_users_reference\" ON \"users\" (\"reference\");\n")
	c.Assert(down, qt.Equals, "DROP INDEX IF EXISTS \"idx_users_reference\";\n")
	c.Assert(plan.Forward.ConcurrentIndexRefs, qt.DeepEquals, []difftypes.IndexRef{{
		Name: "idx_users_reference", TableName: "users",
	}})
	c.Assert(plan.Reverse.ConcurrentIndexDropRefs, qt.HasLen, 0)
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
}

func TestPlanBidirectionalSchemaDiff_ExplicitConcurrentModeRequiresCapability(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		caps       capability.Capabilities
		createMode generator.ConcurrentIndexMode
		dropMode   generator.ConcurrentIndexMode
		wantErr    string
	}{
		{
			name: "sqlite create", dialect: platform.SQLite, caps: capability.SQLite3(),
			createMode: generator.ConcurrentIndexAll,
			wantErr:    `CREATE INDEX CONCURRENTLY requested by diff\.concurrent_index\.create cannot be generated for dialect "sqlite": target capability create_index_concurrently is unavailable\. In ptah\.yaml, unset diff\.concurrent_index`,
		},
		{
			name: "cockroach create", dialect: platform.CockroachDB, caps: capability.CockroachDB23(),
			createMode: generator.ConcurrentIndexAll,
			wantErr:    `CREATE INDEX CONCURRENTLY requested by diff\.concurrent_index\.create cannot be generated for dialect "cockroachdb": target capability create_index_concurrently is unavailable\. In ptah\.yaml, unset diff\.concurrent_index`,
		},
		{
			name: "yugabyte drop", dialect: platform.YugabyteDB, caps: capability.YugabyteDB25(),
			dropMode: generator.ConcurrentIndexAll,
			wantErr:  `DROP INDEX CONCURRENTLY requested by diff\.concurrent_index\.drop cannot be generated for dialect "yugabytedb": target capability drop_index_concurrently is unavailable\. In ptah\.yaml, unset diff\.concurrent_index_drop`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{StructName: "Order", Name: "idx_shared", Fields: []string{"reference"}}, TableName: "users"}})
			diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "idx_old", TableName: "users"}})
			plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
				generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
					DesiredSchema: &schemamodel.Database{},
					CurrentSchema: &catalog.Database{},
					Dialect:       test.dialect,
					Capabilities:  test.caps,
					Policy: generator.BidirectionalPlanPolicy{
						Create: test.createMode,
						Drop:   test.dropMode,
					},
				})

			c.Assert(plan, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_YugabyteExplicitConcurrentCreateKeepsBlockingRollback(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "User", Name: "idx_users_reference", Fields: []string{"reference"},
	}, TableName: "users"}})

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: singleConcurrentIndexSchema(),
			CurrentSchema: &catalog.Database{},
			Dialect:       platform.YugabyteDB,
			Capabilities:  capability.YugabyteDB25(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexAll,
			},
		})

	c.Assert(err, qt.IsNil)
	up, renderErr := builtin.RenderSQLWithCapabilities(
		platform.YugabyteDB,
		capability.YugabyteDB25(),
		plan.Forward.Nodes...,
	)
	c.Assert(renderErr, qt.IsNil)
	down, renderErr := builtin.RenderSQLWithCapabilities(
		platform.YugabyteDB,
		capability.YugabyteDB25(),
		plan.Reverse.Nodes...,
	)
	c.Assert(renderErr, qt.IsNil)
	c.Assert(up, qt.Equals, "CREATE INDEX CONCURRENTLY IF NOT EXISTS \"idx_users_reference\" ON \"users\" (\"reference\");\n")
	c.Assert(down, qt.Equals, "DROP INDEX IF EXISTS \"idx_users_reference\";\n")
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
}

func TestPlanBidirectionalSchemaDiff_AutomaticModeIsBidirectionallyCapabilitySafe(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
	}{
		{
			name: "cockroach stays blocking", dialect: platform.CockroachDB,
			caps: capability.CockroachDB23(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
				StructName: "User", Name: "idx_users_reference", Fields: []string{"reference"},
			}, TableName: "users"}})
			plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
				generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
					DesiredSchema: singleConcurrentIndexSchema(),
					CurrentSchema: &catalog.Database{Tables: []catalog.Table{{
						Name: "users", Type: "BASE TABLE", EstimatedRows: 10,
					}}},
					Dialect:      test.dialect,
					Capabilities: test.caps,
					Policy: generator.BidirectionalPlanPolicy{
						Create: generator.ConcurrentIndexAutomatic,
						Drop:   generator.ConcurrentIndexDisabled,
					},
				})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Forward.ConcurrentIndexRefs, qt.HasLen, 0)
			c.Assert(plan.Reverse.ConcurrentIndexDropRefs, qt.HasLen, 0)
			c.Assert(plan.Forward.RequiresNoTransaction, qt.IsFalse)
			c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
		})
	}
}

func TestPlanBidirectionalSchemaDiff_AutomaticYugabyteCreateKeepsBlockingRollback(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "User", Name: "idx_users_reference", Fields: []string{"reference"},
	}, TableName: "users"}})

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: singleConcurrentIndexSchema(),
			CurrentSchema: &catalog.Database{Tables: []catalog.Table{{
				Name: "users", Type: "BASE TABLE", EstimatedRows: 10,
			}}},
			Dialect:      platform.YugabyteDB,
			Capabilities: capability.YugabyteDB25(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexAutomatic,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Forward.ConcurrentIndexRefs, qt.DeepEquals, []difftypes.IndexRef{{
		Name: "idx_users_reference", TableName: "users",
	}})
	c.Assert(plan.Reverse.ConcurrentIndexDropRefs, qt.HasLen, 0)
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
}

func TestPlanBidirectionalSchemaDiff_ConcurrentDropUsesBlockingReverseCreateWithoutCreateCapability(t *testing.T) {
	c := qt.New(t)
	ref := difftypes.IndexRef{Name: "idx_users_reference", TableName: "users"}
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexRemovals([]difftypes.IndexRef{ref})
	caps := capability.Postgres17().
		With(capability.CreateIndexConcurrently, false).
		With(capability.DropIndexConcurrently, true)
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "users", Type: "BASE TABLE", EstimatedRows: 10}},
		Indexes: []catalog.Index{{
			Name: "idx_users_reference", TableName: "users", Columns: []string{"reference"},
		}},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: &schemamodel.Database{},
			CurrentSchema: current,
			Dialect:       platform.Postgres,
			Capabilities:  caps,
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexAll,
			},
		})

	c.Assert(err, qt.IsNil)
	up, renderErr := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Forward.Nodes...)
	c.Assert(renderErr, qt.IsNil)
	down, renderErr := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Reverse.Nodes...)
	c.Assert(renderErr, qt.IsNil)
	c.Assert(up, qt.Equals, "DROP INDEX CONCURRENTLY IF EXISTS \"idx_users_reference\";\n")
	c.Assert(down, qt.Equals, "CREATE INDEX IF NOT EXISTS \"idx_users_reference\" ON \"users\" (\"reference\");\n")
	c.Assert(plan.Forward.ConcurrentIndexDropRefs, qt.DeepEquals, []difftypes.IndexRef{ref})
	c.Assert(plan.Reverse.ConcurrentIndexRefs, qt.HasLen, 0)
	c.Assert(plan.Forward.RequiresNoTransaction, qt.IsTrue)
	c.Assert(plan.Reverse.RequiresNoTransaction, qt.IsFalse)
}

func TestPlanBidirectionalSchemaDiff_PartitionedParentRefusesExplicitPolicy(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "Event", Name: "idx_events_tenant", Fields: []string{"tenant"},
	}, TableName: "events"}})
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Indexes: []schemamodel.Index{{
			StructName: "Event", Name: "idx_events_tenant", Fields: []string{"tenant"},
		}},
	}

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: &catalog.Database{Tables: []catalog.Table{{
				Name: "events", Type: "BASE TABLE", Partitioned: true,
			}}},
			Dialect:      platform.Postgres,
			Capabilities: capability.Postgres17(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexAll,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})

	c.Assert(plan, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `CREATE INDEX CONCURRENTLY requested by diff\.concurrent_index\.create cannot be generated for partitioned table\(s\): .*`)
}

func concurrentIndexSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Order", Name: "orders", Schema: "app"},
			{StructName: "User", Name: "users", Schema: "audit"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "Order", Name: "idx_shared", Fields: []string{"reference"}},
			{StructName: "User", Name: "idx_shared", Fields: []string{"reference"}},
		},
	}
}

func singleConcurrentIndexSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Indexes: []schemamodel.Index{{
			StructName: "User", Name: "idx_users_reference", Fields: []string{"reference"},
		}},
	}
}

func planMySQLBidirectional(
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
) (*generator.BidirectionalSchemaPlan, error) {
	// A comparison carries the declared tables with the diff.
	diff.DeclaredTables = desired.Tables
	return generator.PlanBidirectionalSchemaDiff(context.Background(),
		generator.BidirectionalSchemaPlanOptions{Runtime: builtintest.Runtime(), Diff: diff,
			DesiredSchema: desired,
			CurrentSchema: current,
			Dialect:       platform.MySQL,
			Capabilities:  capability.MySQL84(),
			Policy: generator.BidirectionalPlanPolicy{
				Create: generator.ConcurrentIndexDisabled,
				Drop:   generator.ConcurrentIndexDisabled,
			},
		})
}

func mysqlReverseMutationPositions(
	nodes []ast.Node,
	table,
	foreignKey,
	column string,
) (dropForeignKey, dropColumn, dropIndex int) {
	dropForeignKey, dropColumn = mysqlReverseForeignKeyAndColumnPositions(
		nodes,
		table,
		foreignKey,
		table,
		column,
	)
	dropIndex = -1
	for position, node := range nodes {
		if typed, ok := node.(*ast.DropIndexNode); ok && typed.Table == table && typed.Name == foreignKey {
			dropIndex = position
		}
	}
	return dropForeignKey, dropColumn, dropIndex
}

func mysqlReverseForeignKeyAndColumnPositions(
	nodes []ast.Node,
	foreignKeyTable,
	foreignKey,
	columnTable,
	column string,
) (dropForeignKey, dropColumn int) {
	dropForeignKey, dropColumn = -1, -1
	for position, node := range nodes {
		typed, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range typed.Operations {
			switch alter := operation.(type) {
			case *ast.DropConstraintOperation:
				if typed.Name == foreignKeyTable && alter.ForeignKey && alter.ConstraintName == foreignKey {
					dropForeignKey = position
				}
			case *ast.DropColumnOperation:
				if typed.Name == columnTable && alter.ColumnName == column {
					dropColumn = position
				}
			}
		}
	}
	return dropForeignKey, dropColumn
}

func singleMySQLForeignKeyDiff(table string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		ConstraintsAdded: []difftypes.ConstraintAdditionInfo{{
			Name: "fk_parent", TableName: table, Type: "FOREIGN KEY",
			Columns: []string{"parent_id"}, ForeignTable: "parents", ForeignColumns: []string{"id"},
		}},
	}
}
