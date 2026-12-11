package goschematodb_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/schemaprep"
	"ptah.run/migration/schemadiff"
)

func TestToDBSchema_PreservesExtendedSchemaObjects(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "app", Comment: "Application"}},
		Tables:  []schemamodel.Table{{StructName: "User", Name: "users", Schema: "app"}},
		Fields:  []schemamodel.Field{{StructName: "User", Name: "id", Type: "bigint"}},
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("pgcrypto"), pgextension.DesiredExtension{Schema: "app"})),
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "app", "email"), Value: &pgtype.DesiredDomain{BaseType: "text", NotNull: true}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "app", "address"),
				Value: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "city", Type: "text"}}}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.RangeKind, "app", "price_range"), Value: &pgtype.DesiredRange{Subtype: "numeric"}})),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired)),
		Sequences: []schemamodel.Sequence{{
			Name:      "order_seq",
			Schema:    "app",
			AsType:    "bigint",
			Increment: new(int64(2)),
		}},
		RLSEnabledTables: []schemamodel.RLSEnabledTable{{
			StructName: "User",
			Table:      "app.users",
		}},
		Grants: []schemamodel.Grant{{
			Role:       "app_user",
			Privileges: []string{"USAGE"},
			OnSequence: "app.order_seq",
		}},
	}
	schemamodel.Finalize(db)

	got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New())))

	c.Assert(got.Schemas, qt.HasLen, 1)
	c.Assert(got.Schemas[0].Comment, qt.Equals, "Application")
	c.Assert(got.Tables[0].RLSEnabled, qt.IsTrue)
	extension, found, err := got.FeatureObjects.Get(pgextension.Ref("pgcrypto"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(extension.Value.(*pgextension.ObservedExtension).Schema, qt.Equals, "app")
	c.Assert(got.Sequences, qt.HasLen, 1)
	c.Assert(got.Sequences[0].Increment, qt.DeepEquals, new(int64(2)))
	domain, found, err := got.FeatureObjects.Get(pgtype.Ref(pgtype.DomainKind, "app", "email"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(domain.Value.(*pgtype.ObservedDomain).NotNull, qt.IsTrue)
	composite, found, err := got.FeatureObjects.Get(pgtype.Ref(pgtype.CompositeKind, "app", "address"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(composite.Value.(*pgtype.ObservedComposite).Attributes, qt.DeepEquals, []pgtype.Attribute{{Name: "city", Type: "text"}})
	rangeType, found, err := got.FeatureObjects.Get(pgtype.Ref(pgtype.RangeKind, "app", "price_range"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(rangeType.Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "numeric"})
	c.Assert(got.Grants, qt.HasLen, 1)
	c.Assert(got.Grants[0].ObjectType, qt.Equals, "SEQUENCE")
	c.Assert(got.Grants[0].Schema, qt.Equals, "app")
	c.Assert(got.Grants[0].ObjectName, qt.Equals, "order_seq")
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), db, got, platform.Postgres, must.Must(builtin.New())))
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("extended HCL objects should not churn: %#v", diff))
}

func TestToDBSchema_FieldLevelConstraintsStayIdempotent(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users"},
			{StructName: "Post", Name: "posts"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{
				StructName: "User",
				Name:       "status",
				Type:       "TEXT",
				Check:      "status IN ('active', 'disabled')",
				CheckName:  "users_status_check",
			},
			{StructName: "Post", Name: "id", Type: "INTEGER", Primary: true},
			{
				StructName:     "Post",
				Name:           "user_id",
				Type:           "INTEGER",
				Foreign:        "users(id)",
				ForeignKeyName: "posts_user_id_fkey",
				OnDelete:       "CASCADE",
			},
		},
	}

	current := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New())))
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), db, current, platform.Postgres, must.Must(builtin.New())))

	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("field-level CHECK/FK should not produce a file-to-file churn diff: %#v", diff))
}

// TestToDBSchema_AColumnCheckAndATableCheckOfOneName_FailurePath is a column's
// CHECK and a table's CHECK under one name. PostgreSQL refuses the second
// with SQLSTATE 42710, and keeping either one would drop a condition the
// author wrote.
func TestToDBSchema_AColumnCheckAndATableCheckOfOneName_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{
			StructName: "User",
			Name:       "status",
			Type:       "TEXT",
			Check:      "status <> ''",
			CheckName:  "users_status_check",
		}},
		Constraints: []schemamodel.Constraint{{
			StructName:      "User",
			Name:            "users_status_check",
			Type:            "CHECK",
			Table:           "users",
			CheckExpression: "status IN ('active', 'disabled')",
		}},
	}

	got, err := goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, schemaprep.ErrDuplicateCheckName)
	c.Assert(err, qt.ErrorMatches, `two CHECK constraints claim the same name: table "users" declares CHECK "users_status_check" and CHECK "users_status_check", `+
		`and the server keeps one CHECK of a name per table: ERROR: check constraint "users_status_check" already exists \(SQLSTATE 42710\)`)
	c.Assert(got, qt.IsNil)
}

func TestToDBSchema_PreservesStructuralObjectIdentities(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Qualified", Schema: "tenant", Name: "data", PrimaryKey: []string{"qualified_id"}},
			{StructName: "Literal", Name: "tenant.data", PrimaryKey: []string{"literal_id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "Qualified", Name: "qualified_id", Type: "INTEGER"},
			{StructName: "Qualified", Name: "id", Type: "INTEGER"},
			{StructName: "Literal", Name: "literal_id", Type: "INTEGER"},
			{StructName: "Literal", Name: "id", Type: "INTEGER"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "Literal", Name: "literal_lookup", TableName: `"tenant.data"`, Fields: []string{"id"}},
			{StructName: "Qualified", Name: "qualified_lookup", TableName: "tenant.data", Fields: []string{"id"}},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:    "Literal",
			Name:          "literal_to_qualified_fk",
			Type:          "FOREIGN KEY",
			Table:         `"tenant.data"`,
			Columns:       []string{"id"},
			ForeignTable:  "tenant.data",
			ForeignColumn: "id",
		}},
		Views: []schemamodel.View{
			{Name: `"tenant.data"`, Body: "SELECT 'literal'"},
			{Name: "tenant.data", Body: "SELECT 'qualified'"},
		},
		MaterializedViews: []schemamodel.MaterializedView{
			{Name: `"tenant.data"`, Body: "SELECT 'literal'"},
			{Name: "tenant.data", Body: "SELECT 'qualified'"},
		},
		Triggers: []schemamodel.Trigger{
			{Name: "literal_trigger", Table: `"tenant.data"`, Timing: "AFTER", Event: "INSERT", Body: "SELECT 1"},
			{Name: "qualified_trigger", Table: "tenant.data", Timing: "AFTER", Event: "INSERT", Body: "SELECT 1"},
		},
		Grants: []schemamodel.Grant{
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: `"tenant.data"`},
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: "tenant.data"},
		},
	}
	schemamodel.Finalize(db)

	got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New())))

	c.Assert(got.Tables[0].Columns[0].IsPrimaryKey, qt.IsTrue)
	c.Assert(got.Tables[0].Columns[1].IsPrimaryKey, qt.IsFalse)
	c.Assert(got.Tables[1].Columns[0].IsPrimaryKey, qt.IsTrue)
	c.Assert(got.Tables[1].Columns[1].IsPrimaryKey, qt.IsFalse)
	c.Assert(got.Indexes[0].QualifiedTableName(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Indexes[1].QualifiedTableName(), qt.Equals, "tenant.data")
	c.Assert(got.Constraints, qt.HasLen, 3)
	c.Assert(got.Constraints[2].QualifiedTableName(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Constraints[2].ForeignSchema, qt.Equals, "tenant")
	c.Assert(*got.Constraints[2].ForeignTable, qt.Equals, "data")
	c.Assert(got.Views[0].QualifiedName(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Views[1].QualifiedName(), qt.Equals, "tenant.data")
	c.Assert(got.MatViews[0].QualifiedName(), qt.Equals, `"tenant.data"`)
	c.Assert(got.MatViews[1].QualifiedName(), qt.Equals, "tenant.data")
	c.Assert(got.Triggers[0].QualifiedTable(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Triggers[1].QualifiedTable(), qt.Equals, "tenant.data")
	c.Assert(got.Grants[0].QualifiedTarget(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Grants[1].QualifiedTarget(), qt.Equals, "tenant.data")

	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), db, got, platform.Postgres, must.Must(builtin.New())))
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("diff: %#v", diff))
}

// TestToDBSchema_PreservesFunctionIdentities pins the local-schema conversion
// used as the current side of schema diff. A qualified function must keep its
// schema separate from its name, while a quoted literal dot remains part of
// the name rather than becoming a qualification boundary.
func TestToDBSchema_PreservesFunctionIdentities(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{Functions: []schemamodel.Function{
		{Name: `"tenant.data"`, Parameters: "literal INTEGER", Returns: "integer", Language: "sql", Body: "SELECT 1"},
		{Name: "tenant.data", Parameters: "value TEXT", Returns: "integer", Language: "sql", Body: "SELECT 2"},
	}}
	schemamodel.Finalize(db)

	got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New())))

	c.Assert(got.Functions, qt.HasLen, 2)
	c.Assert(got.Functions[0].Name, qt.Equals, "tenant.data")
	c.Assert(got.Functions[0].Schema, qt.Equals, "")
	c.Assert(got.Functions[0].QualifiedName(), qt.Equals, `"tenant.data"`)
	c.Assert(got.Functions[0].Parameters, qt.Equals, "literal integer")
	c.Assert(got.Functions[1].Name, qt.Equals, "data")
	c.Assert(got.Functions[1].Schema, qt.Equals, "tenant")
	c.Assert(got.Functions[1].QualifiedName(), qt.Equals, "tenant.data")
	c.Assert(got.Functions[1].Parameters, qt.Equals, "value text")

	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), db, got, platform.Postgres, must.Must(builtin.New())))
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("diff: %#v", diff))
}

// TestToDBSchema_KeepsForceAndRestrictive covers the model-to-catalog half of
// the flags. A comparison of two models goes through this conversion, so a flag
// it drops is a flag that comparison reports as changed on every run, or never.
func TestToDBSchema_KeepsForceAndRestrictive(t *testing.T) {
	tests := []struct {
		name            string
		enablements     []schemamodel.RLSEnabledTable
		restrictive     bool
		wantEnabled     bool
		wantForced      bool
		wantRestrictive bool
	}{{
		name:            "forced and restrictive",
		enablements:     []schemamodel.RLSEnabledTable{{Table: "app.users", Forced: true}},
		restrictive:     true,
		wantEnabled:     true,
		wantForced:      true,
		wantRestrictive: true,
	}, {
		name:            "enabled and permissive",
		enablements:     []schemamodel.RLSEnabledTable{{Table: "app.users"}},
		restrictive:     false,
		wantEnabled:     true,
		wantForced:      false,
		wantRestrictive: false,
	}, {
		name:            "not enabled",
		enablements:     nil,
		restrictive:     false,
		wantEnabled:     false,
		wantForced:      false,
		wantRestrictive: false,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables:           []schemamodel.Table{{StructName: "User", Name: "users", Schema: "app"}},
				Fields:           []schemamodel.Field{{StructName: "User", Name: "id", Type: "bigint"}},
				RLSEnabledTables: test.enablements,
				RLSPolicies: []schemamodel.RLSPolicy{{
					Name: "tenant", Table: "app.users", PolicyFor: "ALL", UsingExpression: "true",
					Restrictive: test.restrictive,
				}},
			}

			got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.Postgres, must.Must(builtin.New())))

			c.Assert(got.Tables, qt.HasLen, 1)
			c.Assert(got.Tables[0].RLSEnabled, qt.Equals, test.wantEnabled)
			c.Assert(got.Tables[0].RLSForced, qt.Equals, test.wantForced)
			c.Assert(got.RLSPolicies, qt.HasLen, 1)
			c.Assert(got.RLSPolicies[0].Restrictive, qt.Equals, test.wantRestrictive)
		})
	}
}

// TestToDBSchema_KeepsAnUnreadTriggerCondition converts a trigger read without
// its WHEN condition back into a catalog. The mark goes with it, so a read
// used as the current side again still says its condition was not read, and a
// comparison does not plan the declared condition over it.
func TestToDBSchema_KeepsAnUnreadTriggerCondition(t *testing.T) {
	tests := []struct {
		name       string
		whenUnread bool
	}{
		{name: "a condition the read could not report", whenUnread: true},
		{name: "a condition the read reported", whenUnread: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
				Fields: []schemamodel.Field{{StructName: "Order", Name: "id", Type: "INT8", Primary: true}},
				Triggers: []schemamodel.Trigger{{
					Name: "touch_orders", Table: "orders", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
					ExecuteFunction: "touch", WhenUnread: test.whenUnread,
				}},
			}

			got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.CockroachDB, must.Must(builtin.New())))

			c.Assert(got.Triggers, qt.HasLen, 1)
			c.Assert(got.Triggers[0].WhenUnread, qt.Equals, test.whenUnread)
		})
	}
}

// TestToDBSchema_KeepsTheFunctionATriggerNames converts a trigger that names
// the function it runs, as a SQL document's EXECUTE FUNCTION does. The catalog
// reports the function a trigger runs, so the converted trigger names it too;
// one that declares a body names none, because Ptah generates its function.
func TestToDBSchema_KeepsTheFunctionATriggerNames(t *testing.T) {
	tests := []struct {
		name     string
		function string
		body     string
	}{
		{name: "a named function", function: "touch"},
		{name: "a qualified function", function: "app.touch"},
		{name: "a body", body: "NEW.touched := now(); RETURN NEW;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
				Fields: []schemamodel.Field{{StructName: "Order", Name: "id", Type: "INT8", Primary: true}},
				Triggers: []schemamodel.Trigger{{
					Name: "touch_orders", Table: "orders", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
					ExecuteFunction: test.function, Body: test.body,
				}},
			}

			got := must.Must(goschematodb.ToDBSchema(t.Context(), db, platform.CockroachDB, must.Must(builtin.New())))

			c.Assert(got.Triggers, qt.HasLen, 1)
			c.Assert(got.Triggers[0].ExecuteFunction, qt.Equals, test.function)
		})
	}
}
