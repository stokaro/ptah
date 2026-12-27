package safety_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
	"ptah.run/migration/risk"
	"ptah.run/migration/safety"
)

func TestClassifySchemaDiff_HighestSeverity(t *testing.T) {
	c := qt.New(t)

	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableChanges{{Name: "users"}},
		TablesModified: []difftypes.TableDiff{
			{
				TableName:      "products",
				ColumnsAdded:   difftypes.ColumnChanges{{Name: "sku"}},
				ColumnsRemoved: difftypes.ColumnChanges{{Name: "legacy_code"}},
			},
		},
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "idx_products_old", TableName: "products"},
		},
		RLSPoliciesRemoved: []difftypes.RLSPolicyRef{
			{PolicyName: "tenant_isolation", TableName: "accounts"},
		},
	}

	findings := safety.ClassifySchemaDiff(diff)

	c.Assert(findings, qt.Contains, safety.Finding{
		Category: "columns_removed",
		Count:    1,
		Severity: safety.Destructive,
	})
	c.Assert(findings, qt.Contains, safety.Finding{
		Category: "rls_policies_removed",
		Count:    1,
		Severity: safety.Destructive,
	})
	c.Assert(findings, qt.Contains, safety.Finding{
		Category: "indexes_removed",
		Count:    1,
		Severity: safety.Warning,
	})
	c.Assert(safety.Highest(findings), qt.Equals, safety.Destructive)
	c.Assert(safety.HasDestructive(findings), qt.IsTrue)
}

func TestClassifySchemaDiff_AggregatesRepeatedCategories(t *testing.T) {
	c := qt.New(t)

	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{
			{TableName: "users", ColumnsAdded: difftypes.ColumnChanges{{Name: "email"}}},
			{TableName: "posts", ColumnsAdded: difftypes.ColumnChanges{{Name: "slug"}, {Name: "status"}}},
		},
	}

	findings := safety.ClassifySchemaDiff(diff)

	c.Assert(findings, qt.DeepEquals, []safety.Finding{
		{
			Category: "columns_added",
			Count:    3,
			Severity: safety.Warning,
		},
	})
	c.Assert(safety.Highest(findings), qt.Equals, safety.Warning)
}

func TestClassifySchemaDiff_DeclaredRenamesAreWarnings(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{Renames: []difftypes.DeclaredRename{
		{From: "app.contacts", To: "app.customers"},
		{Table: "app.customers", From: "address", To: "email"},
		{Table: "app.orders", From: "buyer", To: "customer"},
	}}

	c.Assert(safety.ClassifySchemaDiff(diff), qt.DeepEquals, []safety.Finding{
		{Category: "columns_renamed", Count: 2, Severity: safety.Warning},
		{Category: "tables_renamed", Count: 1, Severity: safety.Warning},
	})
}

func TestClassifySchemaDiff_ExtensionPlacementIsAWarning(t *testing.T) {
	c := qt.New(t)

	findings := safety.ClassifySchemaDiff(&difftypes.SchemaDiff{
		FeatureChanges: []schemaext.ChangeRecord{{Subject: pgextension.Ref("pgcrypto"), Value: &pgextension.Change{
			Before: &pgextension.ObservedExtension{Schema: "public", Relocatable: true},
			After:  &pgextension.DesiredExtension{Schema: "extensions"},
			Schema: "extensions",
		}}},
	})

	c.Assert(findings, qt.DeepEquals, []safety.Finding{{
		Category: "feature_changes:" + string(pgextension.ChangeKind),
		Count:    1,
		Severity: safety.Warning,
	}})
}

func TestClassifyASTStatements(t *testing.T) {
	c := qt.New(t)

	c.Assert(safety.Classify(ast.NewDropTable("users")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(&ast.AlterTableNode{
		Name: "users",
		Operations: []ast.AlterOperation{
			&ast.DropColumnOperation{ColumnName: "legacy_name"},
		},
	}), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(&ast.AlterTableNode{
		Name: "users",
		Operations: []ast.AlterOperation{
			&ast.ModifyColumnOperation{
				Column:       ast.NewColumn("name", "varchar(100)"),
				PreviousType: "varchar(255)",
			},
		},
	}), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(&ast.AlterTableNode{
		Name: "users",
		Operations: []ast.AlterOperation{
			&ast.ModifyColumnOperation{
				Column:       ast.NewColumn("count", "bigint"),
				PreviousType: "integer",
			},
		},
	}), qt.Equals, safety.Warning)
	c.Assert(safety.Classify(&ast.AlterTableNode{
		Name: "users",
		Operations: []ast.AlterOperation{
			&ast.ModifyColumnOperation{
				Column:              ast.NewColumn("nickname", "text"),
				PreviousNullable:    false,
				HasPreviousNullable: true,
			},
		},
	}), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(&ast.AlterTableNode{
		Name: "old_users",
		Operations: []ast.AlterOperation{
			&ast.RenameTableOperation{NewName: "users"},
		},
	}), qt.Equals, safety.Warning)
	c.Assert(safety.Classify(ast.NewIndex("users_email_key", "users", "email").SetUnique()), qt.Equals, safety.Warning)
	c.Assert(safety.Classify(ast.NewRawSQL("DELETE FROM pg_enum WHERE enumlabel = 'archived'")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("DROP TYPE status")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("DROP EXTENSION hstore")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("DROP FUNCTION refresh_user()")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("DROP ROLE old_role")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("DROP POLICY tenant_isolation ON accounts")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("TRUNCATE TABLE audit_log")), qt.Equals, safety.Destructive)
	c.Assert(safety.Classify(ast.NewRawSQL("ALTER TABLE accounts DISABLE ROW LEVEL SECURITY")), qt.Equals, safety.Destructive)
}

func TestAssessHighestSeverity(t *testing.T) {
	c := qt.New(t)

	assessments := safety.Assess([]ast.Node{
		ast.NewIndex("idx_users_email", "users", "email"),
		&ast.AlterTableNode{
			Name: "users",
			Operations: []ast.AlterOperation{
				&ast.RenameColumnOperation{OldName: "name", NewName: "display_name"},
			},
		},
	})

	c.Assert(assessments, qt.HasLen, 2)
	c.Assert(assessments[0].Index, qt.Equals, 1)
	c.Assert(safety.HighestAssessment(assessments), qt.Equals, safety.Warning)
	c.Assert(safety.HasDestructiveAssessment(assessments), qt.IsFalse)
}

func TestRenderJSON(t *testing.T) {
	c := qt.New(t)

	assessments := []safety.StatementAssessment{{
		Index:     1,
		NodeType:  "sql",
		Subject:   "legacy",
		Statement: "DROP TABLE legacy;",
		Severity:  safety.Destructive,
		Reason:    "DROP TABLE removes the table and all rows",
	}}
	var buf bytes.Buffer

	err := safety.RenderJSON(&buf, assessments)

	c.Assert(err, qt.IsNil)
	var report safety.Report
	c.Assert(json.Unmarshal(buf.Bytes(), &report), qt.IsNil)
	c.Assert(report.Highest, qt.Equals, safety.Destructive)
	c.Assert(report.Destructive, qt.IsTrue)
	c.Assert(report.Assessments, qt.DeepEquals, assessments)
}

func TestNewReportDestructiveVerdictDoesNotDependOnAssessmentOrder(t *testing.T) {
	tests := []struct {
		name        string
		assessments []safety.StatementAssessment
	}{
		{
			name: "lint error before destructive assessment",
			assessments: []safety.StatementAssessment{
				{Severity: risk.Error},
				{Severity: safety.Destructive},
			},
		},
		{
			name: "destructive assessment before lint error",
			assessments: []safety.StatementAssessment{
				{Severity: safety.Destructive},
				{Severity: risk.Error},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			report := safety.NewReport(test.assessments)
			c.Assert(report.Highest, qt.Equals, safety.Destructive)
			c.Assert(report.Destructive, qt.IsTrue)
			c.Assert(safety.HasDestructiveAssessment(test.assessments), qt.IsTrue)
		})
	}
}

func TestAssessRenderedSplitsPostgresModifyColumnStatements(t *testing.T) {
	c := qt.New(t)

	assessments, err := safety.AssessRendered(c.Context(), must.Must(builtin.New()), []ast.Node{
		&ast.AlterTableNode{
			Name: "users",
			Operations: []ast.AlterOperation{
				&ast.ModifyColumnOperation{
					Column:              ast.NewColumn("nickname", "varchar(100)"),
					PreviousType:        "varchar(255)",
					PreviousNullable:    false,
					HasPreviousNullable: true,
				},
			},
		},
	}, "postgres")
	c.Assert(err, qt.IsNil)

	byStatement := make(map[string]safety.Severity)
	for _, assessment := range assessments {
		switch {
		case strings.Contains(assessment.Statement, " TYPE "):
			byStatement["type"] = assessment.Severity
		case strings.Contains(assessment.Statement, " DROP NOT NULL"):
			byStatement["drop_not_null"] = assessment.Severity
		case strings.Contains(assessment.Statement, " DROP DEFAULT"):
			byStatement["drop_default"] = assessment.Severity
		}
	}
	c.Assert(byStatement["type"], qt.Equals, safety.Destructive)
	c.Assert(byStatement["drop_not_null"], qt.Equals, safety.Destructive)
	c.Assert(byStatement["drop_default"], qt.Equals, safety.Warning)
}

func TestIsTypeNarrowing(t *testing.T) {
	c := qt.New(t)

	c.Assert(safety.IsTypeNarrowing("varchar(255)", "varchar(100)"), qt.IsTrue)
	c.Assert(safety.IsTypeNarrowing("text", "varchar(255)"), qt.IsTrue)
	c.Assert(safety.IsTypeNarrowing("bigint", "integer"), qt.IsTrue)
	c.Assert(safety.IsTypeNarrowing("integer", "bigint"), qt.IsFalse)
	c.Assert(safety.IsTypeNarrowing("numeric(12,2)", "numeric(10,2)"), qt.IsTrue)
	c.Assert(safety.IsTypeNarrowing("numeric(12,2)", "numeric(12,4)"), qt.IsTrue)
}
