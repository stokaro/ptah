package generator_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// checkedTable declares `t (id, n)` with the CHECK t_n_positive over
// condition, disabled where disabled is set.
func checkedTable(condition string, disabled bool) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "n", Type: "int", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{
			StructName: "T", Table: "t", Name: "t_n_positive", Type: "CHECK", CheckExpression: condition,
			Disabled: disabled,
		}},
	}
}

// heldTable is `t (id, n)` as a catalog reads it, with the CHECKs given.
func heldTable(checks ...catalog.Constraint) *catalog.Database {
	for i := range checks {
		checks[i].Name, checks[i].TableName, checks[i].Type = "t_n_positive", "t", "CHECK"
	}
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", IsNullable: "YES"},
		}}},
		Constraints: checks,
	}
}

// planBothWays compares desired with current on dialect and plans the change
// and its rollback.
func planBothWays(c *qt.C, dialect string, desired *schemamodel.Database, current *catalog.Database) *generator.BidirectionalSchemaPlan {
	c.Helper()
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(dialect)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: dialect, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	return plan
}

// TestReverseOfADisabledConstraint validates in the rollback only a CHECK the
// change disabled and the database keeps. A CHECK the change creates disabled,
// with its table, alone or in place of one of its name, is dropped by the
// rollback, and the SQL Server planner validates before it drops: validated
// there, the rollback fails with error 547 on any row the CHECK refuses and
// never reaches the drop (stokaro/ptah#7359).
func TestReverseOfADisabledConstraint(t *testing.T) {
	enabled := catalog.Constraint{CheckClause: new("n > 0")}
	tests := []struct {
		name      string
		current   *catalog.Database
		condition string
		validated []difftypes.ConstraintValidation
	}{
		{name: "created with its table", current: &catalog.Database{}, condition: "n > 0"},
		{name: "added to a held table", current: heldTable(), condition: "n > 0"},
		{name: "in place of one of its name", current: heldTable(catalog.Constraint{CheckClause: new("n > 1")}), condition: "n > 0"},
		{
			name: "held enabled", current: heldTable(enabled), condition: "n > 0",
			validated: []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, checkedTable(test.condition, true), test.current)

			c.Assert(plan.Forward.Diff.ConstraintsDisabled, qt.HasLen, 1)
			c.Assert(plan.Reverse.Diff.ConstraintsValidated, qt.DeepEquals, test.validated)
		})
	}
}

// TestReverseOfAnEnabledConstraint disables again in the rollback a CHECK the
// change enabled where the database held it disabled. A CHECK held only
// unvalidated, as PostgreSQL holds NOT VALID, has no reverse statement, and
// Oracle, which reads a disabled CHECK and enables it, plans no disable, so
// its rollback leaves the CHECK enabled.
func TestReverseOfAnEnabledConstraint(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     catalog.Constraint
		disabled []difftypes.ConstraintValidation
	}{
		{
			name: "SQL Server, held disabled", dialect: platform.SQLServer,
			held:     catalog.Constraint{CheckClause: new("n > 0"), Disabled: true, NotValid: true},
			disabled: []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
		},
		{
			name: "SQL Server, held untrusted", dialect: platform.SQLServer,
			held: catalog.Constraint{CheckClause: new("n > 0"), NotValid: true},
		},
		{
			name: "PostgreSQL, held NOT VALID", dialect: platform.Postgres,
			held: catalog.Constraint{CheckClause: new("n > 0"), NotValid: true},
		},
		{
			name: "Oracle, held disabled", dialect: platform.Oracle,
			held: catalog.Constraint{CheckClause: new("n > 0"), Disabled: true, NotValid: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, test.dialect, checkedTable("n > 0", false), heldTable(test.held))

			c.Assert(plan.Forward.Diff.ConstraintsValidated, qt.HasLen, 1)
			c.Assert(plan.Reverse.Diff.ConstraintsDisabled, qt.DeepEquals, test.disabled)
			c.Assert(plan.Reverse.Diff.ConstraintsValidated, qt.HasLen, 0)
		})
	}
}

// uncheckedTable declares `t (id, n)` with no CHECK.
func uncheckedTable() *schemamodel.Database {
	declared := checkedTable("n > 0", false)
	declared.Constraints = nil
	return declared
}

// constraintStatements names, in plan order, each statement of nodes that
// adds, drops, enables or disables a constraint. An ADD that checks no row
// the table holds is marked unchecked.
func constraintStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			switch op := operation.(type) {
			case *ast.AddConstraintOperation:
				statements = append(statements,
					"add "+op.Constraint.Name+map[bool]string{true: "(unnamed)"}[op.Constraint.Name == ""]+
						map[bool]string{true: " unchecked"}[op.Disabled])
			case *ast.DropConstraintOperation:
				statements = append(statements, "drop "+op.ConstraintName)
			case *ast.ValidateConstraintOperation:
				statements = append(statements, "validate "+op.ConstraintName)
			case *ast.DisableConstraintOperation:
				statements = append(statements, disableStatement(op))
			}
		}
	}
	return statements
}

// disableStatement names the constraint op disables: by its name, or, for
// one the server named, by the definition the lookup finds it by, among the
// ones the plan added back unnamed or among every one the server named.
func disableStatement(op *ast.DisableConstraintOperation) string {
	if !op.GeneratedName {
		return "disable " + op.ConstraintName
	}
	definition := "CHECK " + op.CheckExpression
	if len(op.Columns) > 0 {
		definition = "FOREIGN KEY (" + strings.Join(op.Columns, ", ") + ") REFERENCES " + op.ForeignTable
	}
	return "disable " + map[bool]string{true: "unnamed", false: "server-named"}[op.Added] + " " + definition
}

// TestReverseOfARemovedDisabledConstraint adds back disabled, in the
// rollback, a CHECK the database held disabled and the change drops or
// replaces: unchecked, then disabled. Measured on SQL Server 2025, added
// checked it fails with error 547 on any row the CHECK refuses, and without
// such a row it comes back enabled where the change found it disabled. One
// the server named goes back unnamed, as the database held it, and the
// disable finds it by its condition: under the name read here it would hold
// a name the server gave in no other database (stokaro/ptah#7461). A CHECK
// held enabled comes back checked, and Oracle, which plans no disable, adds
// it back checked (stokaro/ptah#7370).
func TestReverseOfARemovedDisabledConstraint(t *testing.T) {
	disabled := catalog.Constraint{CheckClause: new("n > 1"), Disabled: true, NotValid: true}
	serverNamed := catalog.Constraint{CheckClause: new("n > 1"), Disabled: true, NotValid: true, GeneratedName: true}
	tests := []struct {
		name       string
		dialect    string
		desired    *schemamodel.Database
		held       catalog.Constraint
		disabled   []difftypes.ConstraintValidation
		statements []string
	}{
		{
			name: "replaced by another condition", dialect: platform.SQLServer, desired: checkedTable("n >= 0", false), held: disabled,
			disabled:   []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
			statements: []string{"drop t_n_positive", "add t_n_positive unchecked", "disable t_n_positive"},
		},
		{
			name: "dropped", dialect: platform.SQLServer, desired: uncheckedTable(), held: disabled,
			disabled:   []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
			statements: []string{"add t_n_positive unchecked", "disable t_n_positive"},
		},
		{
			name: "dropped, named by the server", dialect: platform.SQLServer, desired: uncheckedTable(), held: serverNamed,
			disabled: []difftypes.ConstraintValidation{{
				TableName: "t", Name: "t_n_positive", Type: "CHECK", GeneratedName: true, CheckExpression: "n > 1",
			}},
			statements: []string{"add (unnamed) unchecked", "disable unnamed CHECK n > 1"},
		},
		{
			name: "control: dropped, held enabled", dialect: platform.SQLServer, desired: uncheckedTable(),
			held: catalog.Constraint{CheckClause: new("n > 1")}, statements: []string{"add t_n_positive"},
		},
		{
			name: "control: Oracle, dropped, held disabled", dialect: platform.Oracle, desired: uncheckedTable(), held: disabled,
			statements: []string{"add t_n_positive"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, test.dialect, test.desired, heldTable(test.held))

			c.Assert(plan.Reverse.Diff.ConstraintsDisabled, qt.DeepEquals, test.disabled)
			c.Assert(constraintStatements(plan.Reverse.Nodes), qt.DeepEquals, test.statements)
		})
	}
}

// TestDisabledConstraintAddedToAHeldTable adds a CHECK the declaration holds
// disabled to a table the database holds, alone or in place of one of its
// name, without checking the rows the table holds, then disables it: checked,
// the ADD fails with error 547 on a row the CHECK refuses although the plan
// keeps it disabled (stokaro/ptah#7370). A CHECK the declaration holds
// enforced is added checked.
func TestDisabledConstraintAddedToAHeldTable(t *testing.T) {
	tests := []struct {
		name       string
		desired    *schemamodel.Database
		held       []catalog.Constraint
		statements []string
	}{
		{
			name: "added", desired: checkedTable("n > 0", true),
			statements: []string{"add t_n_positive unchecked", "disable t_n_positive"},
		},
		{
			name: "in place of one of its name", desired: checkedTable("n > 0", true),
			held:       []catalog.Constraint{{CheckClause: new("n > 1")}},
			statements: []string{"drop t_n_positive", "add t_n_positive unchecked", "disable t_n_positive"},
		},
		{
			name: "control: added enforced", desired: checkedTable("n > 0", false),
			statements: []string{"add t_n_positive"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, test.desired, heldTable(test.held...))

			c.Assert(constraintStatements(plan.Forward.Nodes), qt.DeepEquals, test.statements)
		})
	}
}

// serverKeyedTables is `u (id)` and `t (id, u_id)` as a catalog reads them, t
// holding the foreign key key on u_id.
func serverKeyedTables(key catalog.Constraint) *catalog.Database {
	key.Name, key.TableName, key.Type, key.ColumnName = "FK__t__u_id__4AB81AF0", "t", "FOREIGN KEY", "u_id"
	key.ColumnNames, key.ForeignTable, key.ForeignColumn = []string{"u_id"}, new("u"), new("id")
	return &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}},
			{Name: "t", Columns: []catalog.Column{
				{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "u_id", DataType: "int", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{key},
	}
}

// unkeyedTablesOfU declares `u (id)` and `t (id, u_id)` with no foreign key.
func unkeyedTablesOfU() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "U", Name: "u", PrimaryKey: []string{"id"}},
			{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "u_id", Type: "int", Nullable: true},
		},
	}
}

// TestReverseOfARemovedDisabledForeignKey adds back unnamed, in the
// rollback, a foreign key the server named and held disabled that the
// change drops, and disables it by its columns and the table it references
// among the keys the add leaves enabled and not trusted. Added back under the
// name read here, it holds a name the server gave in no other database,
// recorded as its author's (stokaro/ptah#7482). A key a user named goes back
// under its name and is disabled by it. The rollback names the table the key
// references dbo.u, where the read left dbo out.
func TestReverseOfARemovedDisabledForeignKey(t *testing.T) {
	tests := []struct {
		name       string
		held       catalog.Constraint
		statements []string
	}{
		{
			name:       "named by the server",
			held:       catalog.Constraint{Disabled: true, NotValid: true, GeneratedName: true},
			statements: []string{"add (unnamed) unchecked", "disable unnamed FOREIGN KEY (u_id) REFERENCES dbo.u"},
		},
		{
			name:       "named by a user",
			held:       catalog.Constraint{Disabled: true, NotValid: true},
			statements: []string{"add FK__t__u_id__4AB81AF0 unchecked", "disable FK__t__u_id__4AB81AF0"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, unkeyedTablesOfU(), serverKeyedTables(test.held))

			c.Assert(constraintStatements(plan.Reverse.Nodes), qt.DeepEquals, test.statements)
		})
	}
}

// validatedStatements names, in plan order, the constraint each enable of
// nodes finds: by its name, or for one the server named by its definition.
func validatedStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			if op, ok := operation.(*ast.ValidateConstraintOperation); ok {
				statements = append(statements, "validate "+map[bool]string{true: "server-named", false: op.ConstraintName}[op.GeneratedName]+
					" "+op.CheckExpression+strings.Join(op.Columns, ", ")+" "+op.ForeignTable)
			}
		}
	}
	return statements
}

// TestEnableOfAServerNamedConstraint enables a CHECK or a foreign key the
// server named and the database holds disabled, which an unnamed declaration
// pairs with, by its definition: a CHECK by its condition, a foreign key by
// its columns and the table it references. The rollback disables the CHECK
// the same way, among every one the server named rather than among the ones
// a statement before adds. By the name read here, both fail with error 4917
// on a database whose server named the constraint otherwise
// (stokaro/ptah#7482).
func TestEnableOfAServerNamedConstraint(t *testing.T) {
	check := catalog.Constraint{
		Name: "CK__t__n__4AB81AF0", TableName: "t", Type: "CHECK", CheckClause: new("n > 0"),
		Disabled: true, NotValid: true, GeneratedName: true,
	}
	key := catalog.Constraint{Disabled: true, NotValid: true, GeneratedName: true}
	declaredCheck := checkedTable("n > 0", false)
	declaredCheck.Constraints[0].Name = ""
	declaredKey := unkeyedTablesOfU()
	declaredKey.Constraints = []schemamodel.Constraint{{
		StructName: "T", Type: "FOREIGN KEY", Table: "t", Columns: []string{"u_id"}, ForeignTable: "u", ForeignColumns: []string{"id"},
	}}
	held := heldTable()
	held.Constraints = []catalog.Constraint{check}
	tests := []struct {
		name      string
		desired   *schemamodel.Database
		held      *catalog.Database
		validated []string
		disabled  []string
	}{
		{
			name: "a CHECK", desired: declaredCheck, held: held,
			validated: []string{"validate server-named n > 0 "},
			disabled:  []string{"disable server-named CHECK n > 0"},
		},
		{
			name: "a foreign key", desired: declaredKey, held: serverKeyedTables(key),
			validated: []string{"validate server-named u_id dbo.u"},
			disabled:  []string{"disable server-named FOREIGN KEY (u_id) REFERENCES dbo.u"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, test.desired, test.held)

			c.Assert(validatedStatements(plan.Forward.Nodes), qt.DeepEquals, test.validated)
			c.Assert(constraintStatements(plan.Reverse.Nodes), qt.DeepEquals, test.disabled)
		})
	}
}
