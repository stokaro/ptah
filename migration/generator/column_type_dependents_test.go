package generator_test

import (
	"cmp"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/exprkey"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// widenedTable declares `t (id, n bigint)`, with the CHECKs given on table t.
func widenedTable(checks ...schemamodel.Constraint) *schemamodel.Database {
	for i := range checks {
		checks[i].StructName, checks[i].Table, checks[i].Type = "T", "t", "CHECK"
	}
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "n", Type: "bigint", Nullable: true},
		},
		Constraints: checks,
	}
}

// columnChangeStatements names, in plan order, each statement of nodes that
// changes a column, sets or drops its default, or adds, drops, renames or
// disables a constraint. An ADD that checks
// no row the table holds is marked unchecked, and one without a name is `add
// (unnamed)`.
func columnChangeStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			switch op := operation.(type) {
			case *ast.ModifyColumnOperation:
				statements = append(statements, "alter "+op.Column.Name)
			case *ast.AddConstraintOperation:
				statement := "add " + op.Constraint.Name
				if op.Constraint.Name == "" {
					statement = "add (unnamed)"
				}
				if op.Disabled {
					statement += " unchecked"
				}
				statements = append(statements, statement)
			case *ast.DropConstraintOperation:
				statements = append(statements, "drop "+op.ConstraintName)
			case *ast.RenameConstraintOperation:
				statements = append(statements, "rename "+op.From+" to "+op.To)
			case *ast.AlterColumnOperation:
				statements = append(statements, map[ast.AlterColumnAction]string{
					ast.AlterColumnDropDefault: "drop default ", ast.AlterColumnSetDefault: "set default ",
				}[op.Action]+op.ColumnName)
			case *ast.DisableConstraintOperation:
				statements = append(statements, disableStatement(op))
			case *ast.ValidateConstraintOperation:
				statements = append(statements, "validate "+op.ConstraintName)
			}
		}
	}
	return statements
}

// TestColumnTypeChangeUnderACheck_HappyPath changes the type of n from int to
// bigint under a CHECK that reads it. On SQL Server the CHECK leaves ahead of
// the ALTER COLUMN and comes back after it, in the state the database holds
// it in, and the rollback does the same: the server answers the ALTER COLUMN
// with Msg 5074 while a CHECK reads the column, enabled or disabled
// (stokaro/ptah#7371). A disabled CHECK comes back unchecked and disabled. A
// CHECK the change replaces leaves once and comes back with the new
// condition; one it removes does not come back. A CHECK over another column
// stays, and MySQL, which takes the change under a CHECK, plans the column
// change alone.
func TestColumnTypeChangeUnderACheck_HappyPath(t *testing.T) {
	declared := schemamodel.Constraint{Name: "t_n_positive", CheckExpression: "n > 1"}
	tests := []struct {
		name     string
		dialect  string
		desired  *schemamodel.Database
		held     catalog.Constraint
		forward  []string
		rollback []string
	}{
		{
			name: "enabled", dialect: platform.SQLServer, desired: widenedTable(declared),
			held:     catalog.Constraint{CheckClause: new("n > 1")},
			forward:  []string{"drop t_n_positive", "alter n", "add t_n_positive"},
			rollback: []string{"drop t_n_positive", "alter n", "add t_n_positive"},
		},
		{
			name: "disabled", dialect: platform.SQLServer,
			desired:  widenedTable(schemamodel.Constraint{Name: "t_n_positive", CheckExpression: "n > 1", Disabled: true}),
			held:     catalog.Constraint{CheckClause: new("n > 1"), Disabled: true, NotValid: true},
			forward:  []string{"drop t_n_positive", "alter n", "add t_n_positive unchecked", "disable t_n_positive"},
			rollback: []string{"drop t_n_positive", "alter n", "add t_n_positive unchecked", "disable t_n_positive"},
		},
		{
			name: "replaced", dialect: platform.SQLServer,
			desired:  widenedTable(schemamodel.Constraint{Name: "t_n_positive", CheckExpression: "n >= 0"}),
			held:     catalog.Constraint{CheckClause: new("([n]>(1))")},
			forward:  []string{"drop t_n_positive", "alter n", "add t_n_positive"},
			rollback: []string{"drop t_n_positive", "alter n", "add t_n_positive"},
		},
		{
			name: "removed", dialect: platform.SQLServer, desired: widenedTable(),
			held:     catalog.Constraint{CheckClause: new("([n]>(1))")},
			forward:  []string{"drop t_n_positive", "alter n"},
			rollback: []string{"alter n", "add t_n_positive"},
		},
		{
			name: "control: a CHECK over another column", dialect: platform.SQLServer,
			desired:  widenedTable(schemamodel.Constraint{Name: "t_n_positive", CheckExpression: "id > 1"}),
			held:     catalog.Constraint{CheckClause: new("id > 1")},
			forward:  []string{"alter n"},
			rollback: []string{"alter n"},
		},
		{
			name: "control: MySQL", dialect: platform.MySQL, desired: widenedTable(declared),
			held:     catalog.Constraint{CheckClause: new("(`n` > 1)")},
			forward:  []string{"alter n"},
			rollback: []string{"alter n"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, test.dialect, test.desired, heldTable(test.held))

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// serverNamedCheck holds on table t the CHECK clause, under the name SQL
// Server gives an unnamed CHECK on n, in the state disabled says.
func serverNamedCheck(clause string, disabled bool) *catalog.Database {
	current := heldTable()
	current.Constraints = []catalog.Constraint{{
		Name: "CK__t__n__4AB81AF0", TableName: "t", Type: "CHECK", CheckClause: new(clause),
		GeneratedName: true, Disabled: disabled, NotValid: disabled,
	}}
	return current
}

// TestColumnTypeChangeUnderAServerNamedCheck_HappyPath changes the type of n
// under a CHECK the server named, CK__t__n__4AB81AF0, paired with an unnamed
// CHECK on n. It comes back under the name Ptah gives that declaration,
// t_n_check, so the next plan pairs it by name and the rollback drops a name
// the forward plan wrote; the rollback adds it back unnamed, as the database
// held it. One the database holds disabled comes back disabled as t_n_check,
// and the validation the enabled declaration asks for names t_n_check; its
// rollback adds it back unnamed and disables it by its condition, since the
// server names it again where the rollback runs (stokaro/ptah#7461). One the declaration names t_n_check and disables
// is added under that name rather than renamed, since the column change
// dropped the name a rename would start from.
func TestColumnTypeChangeUnderAServerNamedCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		disabled bool
		declared []schemamodel.Constraint
		column   string
		forward  []string
		rollback []string
	}{
		{
			name: "enabled", column: "n > 1",
			forward:  []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check"},
			rollback: []string{"drop t_n_check", "alter n", "add (unnamed)"},
		},
		{
			name: "disabled", disabled: true, column: "n > 1",
			forward:  []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check unchecked", "disable t_n_check", "validate t_n_check"},
			rollback: []string{"drop t_n_check", "alter n", "add (unnamed) unchecked", "disable unnamed CHECK n > 1"},
		},
		{
			name: "disabled and declared disabled as t_n_check", disabled: true,
			declared: []schemamodel.Constraint{{Name: "t_n_check", CheckExpression: "n > 1", Disabled: true}},
			forward:  []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check unchecked", "disable t_n_check"},
			rollback: []string{"drop t_n_check", "alter n", "add (unnamed) unchecked", "disable unnamed CHECK n > 1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := widenedTable(test.declared...)
			desired.Fields[1].Check = test.column

			plan := planBothWays(c, platform.SQLServer, desired, serverNamedCheck("n > 1", test.disabled))

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// TestColumnTypeChangeUnderServerNamedChecks_HappyPath changes the type of n
// under CHECKs the server named, beside other CHECKs of the schema. Each comes
// back under the name of the declaration the comparison pairs it with, which
// Ptah numbers past every name the schema holds, so two never take one name
// and none takes a name another CHECK holds; the rollback adds each back
// unnamed.
//
//   - Two on n, one written on n and one on the table, as a SQL file reads
//     them: t_n_check and t_n_check1.
//   - One beside a CHECK named t_n_check on id: the declaration of n's CHECK
//     takes t_n_check1.
//   - One over n and id, declared on the table: t_check.
//
// A new CHECK the declaration names t_n_check beside one the server named is
// measured on the server: without the names a read of the server resolves,
// the rollback's projection takes every addition beside a held constraint for
// a conflict.
func TestColumnTypeChangeUnderServerNamedChecks_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     []catalog.Constraint
		checks   []schemamodel.Constraint
		column   string
		forward  []string
		rollback []string
	}{
		{
			name: "two on one column",
			held: []catalog.Constraint{
				{Name: "CK__t__n__4AB81AF0", Type: "CHECK", CheckClause: new("n > 0"), GeneratedName: true},
				{Name: "CK__t__n__4BAC3F29", Type: "CHECK", CheckClause: new("n < 100"), GeneratedName: true},
			},
			checks: []schemamodel.Constraint{{Name: "t_n_check1", NameDerived: true, CheckExpression: "n < 100"}},
			column: "n > 0",
			forward: []string{
				"drop CK__t__n__4AB81AF0", "drop CK__t__n__4BAC3F29", "alter n", "add t_n_check", "add t_n_check1",
			},
			rollback: []string{"drop t_n_check", "drop t_n_check1", "alter n", "add (unnamed)", "add (unnamed)"},
		},
		{
			name: "beside a CHECK named t_n_check on another column",
			held: []catalog.Constraint{
				{Name: "CK__t__n__4AB81AF0", Type: "CHECK", CheckClause: new("n > 0"), GeneratedName: true},
				{Name: "t_n_check", Type: "CHECK", CheckClause: new("id > 0")},
			},
			checks:   []schemamodel.Constraint{{Name: "t_n_check", CheckExpression: "id > 0"}},
			column:   "n > 0",
			forward:  []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check1"},
			rollback: []string{"drop t_n_check1", "alter n", "add (unnamed)"},
		},
		{
			name: "over two columns",
			held: []catalog.Constraint{
				{Name: "CK__t__4AB81AF0", Type: "CHECK", CheckClause: new("n > id"), GeneratedName: true},
			},
			checks:   []schemamodel.Constraint{{Name: "t_check", NameDerived: true, CheckExpression: "n > id"}},
			forward:  []string{"drop CK__t__4AB81AF0", "alter n", "add t_check"},
			rollback: []string{"drop t_check", "alter n", "add (unnamed)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := widenedTable(test.checks...)
			desired.Fields[1].Check = test.column
			current := heldTable()
			current.Constraints = test.held
			for i := range current.Constraints {
				current.Constraints[i].TableName = "t"
			}

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// TestColumnTypeChangeBesideAKeyRename_HappyPath changes the type of n under a
// CHECK the server named while the same plan renames the primary key of t.
// The rollback starts from the table the forward plan leaves, which the SQL
// Server constraint projection predicts: without it the rollback has no table
// to read the CHECK from, changes n under t_n_check and fails with Msg 5074.
func TestColumnTypeChangeBesideAKeyRename_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		heldKey  string
		keyName  string
		forward  []string
		rollback []string
	}{
		{
			name: "renamed key", heldKey: "t_a", keyName: "t_b",
			forward:  []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check", "rename t_a to t_b"},
			rollback: []string{"drop t_n_check", "alter n", "add (unnamed)", "rename t_b to t_a"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := widenedTable()
			desired.Fields[1].Check = "n > 0"
			desired.Tables[0].PrimaryKeyName = test.keyName
			current := serverNamedCheck("n > 0", false)
			current.Constraints = append(current.Constraints, catalog.Constraint{
				Name: test.heldKey, TableName: "t", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
			})

			plan := planSQLServerBothWays(c, desired, current,
				"t", "id", "n", test.heldKey, test.keyName, "CK__t__n__4AB81AF0", "t_n_check", "t_pkey",
			)

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// addedChecks lists, in plan order, each CHECK nodes add as `name:
// condition`, with `(unnamed)` for one added without a name.
func addedChecks(nodes []ast.Node) []string {
	var added []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			add, ok := operation.(*ast.AddConstraintOperation)
			if !ok || add.Constraint.Type != ast.CheckConstraint {
				continue
			}
			name := cmp.Or(add.Constraint.Name, "(unnamed)")
			added = append(added, name+": "+add.Constraint.Expression)
		}
	}
	return added
}

// TestColumnTypeChangeUnderChecksTheServerRespells_HappyPath widens s under
// two CHECKs the server named, one written on s and one on the table, whose
// conditions differ only inside their string literals once the server has
// respelled one of them. SQL Server stores s IN ('x', 'a') as ([s]='a' OR
// [s]='x'), which differs from ([s]='A' OR [s]='X') only in case, and s IN
// ('z', 'a b') as ([s]='a b' OR [s]='z'), which differs from ([s]='ab' OR
// [s]='z') only in a space. The comparison pairs each held CHECK through the
// server's spelling of each declaration, comparing literals byte for byte,
// and the plan adds each back under the name of the declaration it answers
// for: paired by a rule that folds case or drops spaces, the two names swap,
// the next plan is not synced, and the rollback drops names the database does
// not hold.
func TestColumnTypeChangeUnderChecksTheServerRespells_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		column     string
		table      string
		heldColumn string
		heldTable  string
	}{
		{
			name: "literals apart by case", column: "s IN ('x', 'a')", table: "s = 'A' OR s = 'X'",
			heldColumn: "([s]='a' OR [s]='x')", heldTable: "([s]='A' OR [s]='X')",
		},
		{
			name: "literals apart by a space", column: "s IN ('z', 'a b')", table: "s = 'ab' OR s = 'z'",
			heldColumn: "([s]='a b' OR [s]='z')", heldTable: "([s]='ab' OR [s]='z')",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType("NVARCHAR(10)", "nvarchar(20)", "", nil, []catalog.Constraint{
				{Name: "CK__t__s__4AB81AF0", TableName: "t", Type: "CHECK", CheckClause: new(test.heldColumn), GeneratedName: true},
				{Name: "CK__t__4BAC3F29", TableName: "t", Type: "CHECK", CheckClause: new(test.heldTable), GeneratedName: true},
			})
			desired.Fields[1].Check = test.column
			desired.Constraints = []schemamodel.Constraint{{
				StructName: "T", Table: "t", Type: "CHECK", Name: "t_s_check1", NameDerived: true, CheckExpression: test.table,
			}}
			semantics := identifier.ForDialect(platform.SQLServer)
			opts := &config.CompareOptions{Dialect: platform.SQLServer, CheckExpressions: map[string]config.CheckExpression{
				exprkey.Check(semantics, "t", "t_s_check"):  {Expression: test.heldColumn, Resolved: true},
				exprkey.Check(semantics, "t", "t_s_check1"): {Expression: test.heldTable, Resolved: true},
			}}
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, opts, runtime)
			c.Assert(err, qt.IsNil)

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(addedChecks(plan.Forward.Nodes), qt.DeepEquals, []string{
				"t_s_check: " + test.heldColumn, "t_s_check1: " + test.heldTable,
			})
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{
				"drop t_s_check", "drop t_s_check1", "alter s", "add (unnamed)", "add (unnamed)",
			})
		})
	}
}

// tableStatements names, in plan order, each statement of nodes that
// [columnChangeStatements] names, behind the table it changes.
func tableStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, statement := range columnChangeStatements([]ast.Node{alter}) {
			statements = append(statements, alter.Name+": "+statement)
		}
	}
	return statements
}

// holderFixture describes, for [besideTableU], a table u beside t that holds
// a constraint.
type holderFixture struct {
	// schema is the schema of u, the default one where it is empty.
	schema string
	// uType is the type the declaration gives u.m, held as int. Where it is
	// empty, the declaration drops u.
	uType string
	// referenced adds c (id, u_m), held with fk_c over u(m), which the
	// declaration drops, and kept otherwise.
	referenced bool
	// referencingType is the type the declaration gives c.u_m, held as int;
	// int where it is empty.
	referencingType string
	// keyless leaves u's primary key out of the declaration.
	keyless bool
	// rekeyed holds u.m NOT NULL and declares u's primary key on m, without a
	// name, rather than on id.
	rekeyed bool
	// keyName names u's primary key in the declaration.
	keyName string
	// unique declares u.m UNIQUE, without a name.
	unique bool
	// defaultName holds u.m with DEFAULT 0 under that name, which the
	// declaration keeps without a name.
	defaultName string
	// declaredDefault is the name the declaration gives the default of u.m,
	// where defaultName holds one; "-" drops the default.
	declaredDefault string
	// columnDropped leaves u.m out of the declaration, which keeps u.
	columnDropped bool
	// held is the constraint u holds, which the declaration drops unless it
	// declares it without a name. A held constraint without a name is none.
	held catalog.Constraint
}

// besideTableU declares t with an unnamed CHECK on n, widened to bigint, and
// holds it on int under the CHECK the server named, beside u (id, m int) as
// fixture describes it.
func besideTableU(fixture holderFixture) (*schemamodel.Database, *catalog.Database) {
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"
	current := heldTable()
	current.Tables = append(current.Tables, catalog.Table{Name: "u", Schema: fixture.schema, Columns: []catalog.Column{
		{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
		{Name: "m", DataType: "int", IsNullable: "YES"},
	}})
	current.Constraints = []catalog.Constraint{
		{Name: "CK__t__n__4AB81AF0", TableName: "t", Type: "CHECK", CheckClause: new("n > 0"), GeneratedName: true},
	}
	if fixture.held.Name != "" {
		held := fixture.held
		held.TableName, held.Schema = "u", fixture.schema
		current.Constraints = append(current.Constraints, held)
	}
	if fixture.defaultName != "" {
		current.Tables[1].Columns[1].ColumnDefault = new("0")
		current.Tables[1].Columns[1].DefaultConstraintName = fixture.defaultName
	}
	if fixture.rekeyed {
		current.Tables[1].Columns[1].IsNullable = "NO"
	}
	if fixture.referenced {
		current.Tables = append(current.Tables, catalog.Table{Name: "c", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "u_m", DataType: "int", IsNullable: "YES"},
		}})
		current.Constraints = append(current.Constraints, catalog.Constraint{
			Name: "fk_c", TableName: "c", Type: "FOREIGN KEY", ColumnName: "u_m", ColumnNames: []string{"u_m"},
			ForeignTable: new("u"), ForeignColumn: new("m"), ForeignColumns: []string{"m"},
		})
		desired.Tables = append(desired.Tables, schemamodel.Table{StructName: "C", Name: "c", PrimaryKey: []string{"id"}})
		desired.Fields = append(desired.Fields,
			schemamodel.Field{StructName: "C", Name: "id", Type: "int", Primary: true},
			schemamodel.Field{StructName: "C", Name: "u_m", Type: cmp.Or(fixture.referencingType, "int"), Nullable: true},
		)
	}
	if fixture.uType == "" {
		return desired, current
	}
	key := []string{"id"}
	if fixture.keyless {
		key = nil
	}
	if fixture.rekeyed {
		key = []string{"m"}
	}
	desired.Tables = append(desired.Tables, schemamodel.Table{
		StructName: "U", Name: "u", Schema: fixture.schema, PrimaryKey: key, PrimaryKeyName: fixture.keyName,
	})
	m := schemamodel.Field{
		StructName: "U", Name: "m", Type: fixture.uType, Nullable: !fixture.rekeyed, Unique: fixture.unique, Primary: fixture.rekeyed,
	}
	if fixture.defaultName != "" && fixture.declaredDefault != "-" {
		m.Default, m.DefaultSet, m.DefaultConstraintName = "0", true, fixture.declaredDefault
	}
	id := schemamodel.Field{StructName: "U", Name: "id", Type: "int", Primary: !fixture.keyless && !fixture.rekeyed}
	desired.Fields = append(desired.Fields, id)
	if !fixture.columnDropped {
		desired.Fields = append(desired.Fields, m)
	}
	return desired, current
}

// TestColumnTypeChangeUnderACheckNameAnotherTableGivesUp_HappyPath changes
// the type of n under a CHECK the server named, which comes back as t_n_check,
// while u holds a constraint of that name that the declaration drops. SQL
// Server holds constraint names per schema and refuses a second t_n_check
// with error 2714 while u's stands, so u's constraint goes ahead of the column
// change, once, and the removals after the column change leave it alone.
//
//   - Under the default collation T_N_CHECK is the same name.
//   - A CHECK of u over a column whose type changes too leaves with the column
//     changes, and only there.
//   - A foreign key goes the same way: nothing depends on it. One over a
//     column whose type changes too leaves with the foreign keys the column
//     changes take, and only there.
//   - A unique constraint goes too, after the foreign key c.fk_c over it that
//     the declaration drops: SQL Server refuses to drop a key a foreign key
//     references with error 3725. Where c.u_m changes type too, the column
//     changes drop c.fk_c already, and the plan drops it once.
//   - A primary key goes the same way. One the declaration renames is
//     renamed there instead, and the rollback renames it back after t's CHECK
//     is gone. Dropped ahead, the key is gone, and the rename where keys are
//     renamed renames t's CHECK.
//   - In another schema, u's CHECK holds another name, and goes with the
//     removals after the ADD. A default of u there holds another name too,
//     and stays.
//
// The rollback adds t's CHECK back unnamed after its column change and u's
// constraint after that, once t_n_check is free again, then c.fk_c. Left with
// the removals, u's drop runs after the ADD, which fails.
func TestColumnTypeChangeUnderACheckNameAnotherTableGivesUp_HappyPath(t *testing.T) {
	check := catalog.Constraint{Name: "t_n_check", Type: "CHECK", CheckClause: new("m > 0")}
	tests := []struct {
		name     string
		fixture  holderFixture
		forward  []string
		rollback []string
	}{
		{
			name:     "a CHECK of another table",
			fixture:  holderFixture{uType: "int", held: check},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: add t_n_check"},
		},
		{
			name: "a CHECK of another table in another case",
			fixture: holderFixture{uType: "int", held: catalog.Constraint{
				Name: "T_N_CHECK", Type: "CHECK", CheckClause: new("m > 0"),
			}},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: drop T_N_CHECK", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: add T_N_CHECK"},
		},
		{
			name:    "a CHECK of another table over a column that changes too",
			fixture: holderFixture{uType: "bigint", held: check},
			forward: []string{
				"t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "t: alter n", "u: alter m", "t: add t_n_check",
			},
			rollback: []string{"t: drop t_n_check", "t: alter n", "u: alter m", "t: add (unnamed)", "u: add t_n_check"},
		},
		{
			name: "a foreign key of another table",
			fixture: holderFixture{uType: "int", held: catalog.Constraint{
				Name: "t_n_check", Type: "FOREIGN KEY", ColumnName: "m", ColumnNames: []string{"m"},
				ForeignTable: new("t"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
			}},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: add t_n_check"},
		},
		{
			name: "a foreign key of another table over a column that changes too",
			fixture: holderFixture{uType: "bigint", held: catalog.Constraint{
				Name: "t_n_check", Type: "FOREIGN KEY", ColumnName: "m", ColumnNames: []string{"m"},
				ForeignTable: new("t"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
			}},
			forward: []string{
				"u: drop t_n_check", "t: drop CK__t__n__4AB81AF0", "t: alter n", "u: alter m", "t: add t_n_check",
			},
			rollback: []string{"t: drop t_n_check", "t: alter n", "u: alter m", "t: add (unnamed)", "u: add t_n_check"},
		},
		{
			name: "a unique constraint of another table that a dropped foreign key references",
			fixture: holderFixture{uType: "int", referenced: true, held: catalog.Constraint{
				Name: "t_n_check", Type: "UNIQUE", ColumnName: "m", ColumnNames: []string{"m"},
			}},
			forward: []string{
				"c: drop fk_c", "t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "t: alter n", "t: add t_n_check",
			},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: add t_n_check", "c: add fk_c"},
		},
		{
			name: "a unique constraint of another table under a dropped foreign key over a column that changes too",
			fixture: holderFixture{uType: "int", referenced: true, referencingType: "bigint", held: catalog.Constraint{
				Name: "t_n_check", Type: "UNIQUE", ColumnName: "m", ColumnNames: []string{"m"},
			}},
			forward: []string{
				"c: drop fk_c", "t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "c: alter u_m", "t: alter n", "t: add t_n_check",
			},
			rollback: []string{
				"t: drop t_n_check", "c: alter u_m", "t: alter n", "t: add (unnamed)", "u: add t_n_check", "c: add fk_c",
			},
		},
		{
			name: "a primary key of another table",
			fixture: holderFixture{uType: "int", keyless: true, held: catalog.Constraint{
				Name: "t_n_check", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
			}},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: drop t_n_check", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: add t_n_check"},
		},
		{
			name: "a primary key of another table the declaration renames",
			fixture: holderFixture{uType: "int", keyName: "u_pk", held: catalog.Constraint{
				Name: "t_n_check", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
			}},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: rename t_n_check to u_pk", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: rename u_pk to t_n_check"},
		},
		{
			name: "a primary key of another table the declaration renames in another case",
			fixture: holderFixture{uType: "int", keyName: "u_pk", held: catalog.Constraint{
				Name: "T_N_CHECK", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
			}},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "u: rename T_N_CHECK to u_pk", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "u: rename u_pk to T_N_CHECK"},
		},
		{
			name:     "a CHECK of a table in another schema",
			fixture:  holderFixture{schema: "s2", uType: "int", held: check},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "t: alter n", "t: add t_n_check", "s2.u: drop t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)", "s2.u: add t_n_check"},
		},
		{
			name:     "a default of another table the declaration drops",
			fixture:  holderFixture{uType: "int", defaultName: "t_n_check", declaredDefault: "-"},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "t: alter n", "u: drop default m", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "u: set default m", "t: add (unnamed)"},
		},
		{
			name:     "a default of another table the declaration renames",
			fixture:  holderFixture{uType: "int", defaultName: "T_N_CHECK", declaredDefault: "u_m_df"},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "t: alter n", "u: rename T_N_CHECK to u_m_df", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "u: rename u_m_df to T_N_CHECK", "t: add (unnamed)"},
		},
		{
			name:     "a default of a table in another schema that the declaration keeps",
			fixture:  holderFixture{schema: "s2", uType: "int", defaultName: "t_n_check"},
			forward:  []string{"t: drop CK__t__n__4AB81AF0", "t: alter n", "t: add t_n_check"},
			rollback: []string{"t: drop t_n_check", "t: alter n", "t: add (unnamed)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := besideTableU(test.fixture)

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(tableStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(tableStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// longNamedTable declares a table of 90 characters with a column of 50 under
// an unnamed CHECK, widened to bigint, and holds it on int under the CHECK the
// server named.
func longNamedTable() (*schemamodel.Database, *catalog.Database) {
	table, column := strings.Repeat("t", 90), strings.Repeat("c", 50)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: table, PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: column, Type: "bigint", Nullable: true, Check: column + " > 0"},
		},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: table, Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: column, DataType: "int", IsNullable: "YES"},
		}}},
		Constraints: []catalog.Constraint{{
			Name: "CK__tttttttt__ccccc__4AB81AF0", TableName: table, Type: "CHECK",
			CheckClause: new(column + " > 0"), GeneratedName: true,
		}},
	}
	return desired, current
}

// heldNameTable declares t with an unnamed CHECK on n, widened to bigint, and
// holds it on int under the CHECK the server named, beside a UNIQUE named
// t_n_check on id that the declaration drops.
func heldNameTable() (*schemamodel.Database, *catalog.Database) {
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"
	current := heldTable()
	current.Constraints = []catalog.Constraint{
		{Name: "CK__t__n__4AB81AF0", TableName: "t", Type: "CHECK", CheckClause: new("n > 0"), GeneratedName: true},
		{Name: "t_n_check", TableName: "t", Type: "UNIQUE", ColumnName: "id", ColumnNames: []string{"id"}},
	}
	return desired, current
}

func TestLongDerivedCheckNameSurvivesColumnChange(t *testing.T) {
	c := qt.New(t)
	desired, current := longNamedTable()
	column := strings.Repeat("c", 50)
	name := strings.Repeat("t", 90) + "_" + column[:37]
	plan := planBothWays(c, platform.SQLServer, desired, current)
	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{
		"drop CK__tttttttt__ccccc__4AB81AF0", "alter " + column, "add " + name,
	})
	c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{
		"drop " + name, "alter " + column, "add (unnamed)",
	})
}

// TestColumnTypeChangeUnderAServerNamedCheck_FailurePath refuses to change
// the type of a column under a CHECK the server named where the name of the
// declaration it answers for is not one the plan can add it back under:
// longer than the 128 characters SQL Server takes, which it refuses with
// error 103, or held where the CHECK comes back, which it refuses with error
// 2714. Another constraint of the table holds it there, and so does a CHECK
// of a table the declaration drops, since the plan drops the table only after
// the column change. A key or a default of a table the diff leaves alone holds
// it past the change, since the declaration leaves it unnamed and so keeps the
// name the database holds, and so does a key the declaration drops and adds
// back under its name. The refusal names the name and its holder, and a
// remedy that works for that holder: giving the CHECK the held name fails with
// error 2714 too, and dropping a holder whose name stays frees nothing. Added
// back unnamed, the CHECK would take a name the rollback cannot know.
func TestColumnTypeChangeUnderAServerNamedCheck_FailurePath(t *testing.T) {
	tests := []struct {
		name         string
		fixture      func() (*schemamodel.Database, *catalog.Database)
		overridePair func(*difftypes.SchemaDiff)
		message      string
	}{
		{
			name:    "a diff with an oversized name",
			fixture: longNamedTable,
			overridePair: func(diff *difftypes.SchemaDiff) {
				// The comparison fits derived names. A caller can also
				// supply a diff with its own pairing to the planner.
				diff.TablesModified[0].ServerNamedChecks["CK__tttttttt__ccccc__4AB81AF0"] =
					strings.Repeat("t", 90) + "_" + strings.Repeat("c", 50) + "_check"
			},
			message: `.*cannot change while CHECK "CK__tttttttt__ccccc__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t{90}_c{50}_check", which is longer than the 128 characters SQL Server takes for a constraint; ` +
				`give the CHECK a shorter name in the same change`,
		},
		{
			name:    "a name the table holds",
			fixture: heldNameTable,
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which UNIQUE constraint "t_n_check" of table "t" holds until after the column change; ` +
				`give the CHECK a name no constraint in the schema holds, or drop that constraint in a change of its own first`,
		},
		{
			name: "a name a table the declaration drops holds",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{held: catalog.Constraint{Name: "t_n_check", Type: "CHECK", CheckClause: new("m > 0")}})
			},
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which CHECK constraint "t_n_check" of table "u" holds until after the column change; ` +
				`give the CHECK a name no constraint in the schema holds, or drop that constraint in a change of its own first`,
		},
		{
			name: "a name a primary key of a table the declaration keeps holds in another case",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{uType: "int", held: catalog.Constraint{
					Name: "T_N_CHECK", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
				}})
			},
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which PRIMARY KEY constraint "T_N_CHECK" of table "u" holds past the column change; ` +
				`give the CHECK a name no constraint in the schema holds, in the same change, ` +
				`or give that constraint another name in a change of its own first`,
		},
		{
			name: "a name a unique constraint of a table the declaration keeps holds",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{uType: "int", unique: true, held: catalog.Constraint{
					Name: "t_n_check", Type: "UNIQUE", ColumnName: "m", ColumnNames: []string{"m"},
				}})
			},
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which UNIQUE constraint "t_n_check" of table "u" holds past the column change; ` +
				`give the CHECK a name no constraint in the schema holds, in the same change, ` +
				`or give that constraint another name in a change of its own first`,
		},
		{
			// The default leaves with its column, so the stop is the column
			// removal SQL Server plans refuse, and the refusal says so.
			name: "a name the default of a column the declaration drops holds",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{uType: "int", defaultName: "t_n_check", columnDropped: true})
			},
			message: `.*SQL Server planner does not support automatic DROP COLUMN for u; ` +
				`write an explicit migration that drops dependent constraints and indexes first`,
		},
		{
			name: "a name a default of a table the declaration keeps holds in another case",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{uType: "int", defaultName: "T_N_CHECK"})
			},
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which DEFAULT constraint "T_N_CHECK" of table "u" holds past the column change; ` +
				`give the CHECK a name no constraint in the schema holds, in the same change, ` +
				`or give that constraint another name in a change of its own first`,
		},
		{
			name: "a name a primary key the declaration adds back holds",
			fixture: func() (*schemamodel.Database, *catalog.Database) {
				return besideTableU(holderFixture{uType: "int", rekeyed: true, held: catalog.Constraint{
					Name: "t_n_check", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"},
				}})
			},
			message: `.*cannot change while CHECK "CK__t__n__4AB81AF0", which the server named, reads it: ` +
				`it comes back as "t_n_check", which PRIMARY KEY constraint "t_n_check" of table "u" holds past the column change; ` +
				`give the CHECK a name no constraint in the schema holds, in the same change, ` +
				`or give that constraint another name in a change of its own first`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := test.fixture()
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
			c.Assert(err, qt.IsNil)

			if test.overridePair != nil {
				test.overridePair(diff)
			}
			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.message)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// columnSOfType holds `t (id int, s)` with s of heldType, read as the SQL
// Server reader reads a column, and the indexes and constraints given; and
// declares t with s of declaredType and the indexes given. Where computed is
// not empty, t holds a computed column n1 over it as well, declared as a plain
// column: the refusal under test comes before the plan meets that change. A held index or constraint the declaration leaves out is dropped
// after the column changes, too late for the ALTER COLUMN, so it blocks the
// change as one the declaration keeps does.
func columnSOfType(heldType, declaredType, computed string, indexes []catalog.Index, constraints []catalog.Constraint) (*schemamodel.Database, *catalog.Database) {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "s", Type: declaredType, Nullable: true},
		},
	}
	for _, index := range indexes {
		desired.Indexes = append(desired.Indexes, schemamodel.Index{
			StructName: "T", Name: index.Name, Fields: index.Columns, IncludeColumns: index.IncludeColumns,
		})
	}
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "id", DataType: "INT", ColumnType: "INT", IsNullable: "NO", IsPrimaryKey: true, TypeIsDeclaredText: true},
			{Name: "s", DataType: strings.ToUpper(strings.Split(heldType, "(")[0]), ColumnType: heldType, IsNullable: "YES", TypeIsDeclaredText: true},
		}}},
		Indexes:     indexes,
		Constraints: constraints,
	}
	if computed != "" {
		desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "T", Name: "n1", Type: "int", Nullable: true})
		current.Tables[0].Columns = append(current.Tables[0].Columns, catalog.Column{
			Name: "n1", DataType: "INT", ColumnType: "INT", IsNullable: "YES", TypeIsDeclaredText: true, GeneratedExpression: new(computed),
		})
	}
	return desired, current
}

// TestColumnTypeChangeUnderAnIndexOrAKey_HappyPath changes a column an index
// reads, as a key or as an included column, to a longer length of the same
// varying type, which SQL Server takes with the index in place (measured on
// SQL Server 2025), so the plan is the column change alone.
func TestColumnTypeChangeUnderAnIndexOrAKey_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		declared string
		index    catalog.Index
	}{
		{
			name: "longer nvarchar under an index", held: "NVARCHAR(10)", declared: "nvarchar(20)",
			index: catalog.Index{Name: "ix_s", TableName: "t", Columns: []string{"s"}},
		},
		{
			name: "longer varbinary included in an index", held: "VARBINARY(10)", declared: "varbinary(20)",
			index: catalog.Index{Name: "ix_id", TableName: "t", Columns: []string{"id"}, IncludeColumns: []string{"s"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType(test.held, test.declared, "", []catalog.Index{test.index}, nil)

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"alter s"})
		})
	}
}

// TestSameTypeColumnChangeUnderAKey_FailurePath refuses a change of the
// length, precision or scale of a column that SQL Server refuses while an
// index, a key or a computed column reads it, measured on SQL Server 2025: an
// index takes only a longer varchar, nvarchar or varbinary short of max, and
// a computed column takes no change at all. A shorter length is the rollback
// of a longer one, so the plan leaves it to the server.
func TestSameTypeColumnChangeUnderAKey_FailurePath(t *testing.T) {
	tests := []struct {
		name        string
		held        string
		declared    string
		computed    string
		indexes     []catalog.Index
		constraints []catalog.Constraint
		want        string
	}{
		{
			name: "longer decimal under a unique constraint", held: "DECIMAL(10,2)", declared: "decimal(12,2)",
			indexes:     []catalog.Index{{Name: "uq_s", TableName: "t", Columns: []string{"s"}, IsUnique: true}},
			constraints: []catalog.Constraint{{Name: "uq_s", TableName: "t", Type: "UNIQUE", ColumnNames: []string{"s"}}},
			want:        `.*column "s" of table "t" cannot change while unique constraint "uq_s" depends on it.*`,
		},
		{
			name: "nvarchar to max included in an index", held: "NVARCHAR(10)", declared: "nvarchar(max)",
			indexes: []catalog.Index{{Name: "ix_id", TableName: "t", Columns: []string{"id"}, IncludeColumns: []string{"s"}}},
			want:    `.*column "s" of table "t" cannot change while index "ix_id" depends on it.*`,
		},
		{
			name: "longer nvarchar under a computed column", held: "NVARCHAR(10)", declared: "nvarchar(20)", computed: "(len([s]))",
			want: `.*column "s" of table "t" cannot change while computed column "n1" depends on it.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType(test.held, test.declared, test.computed, test.indexes, test.constraints)
			for _, constraint := range test.constraints {
				desired.Constraints = append(desired.Constraints, schemamodel.Constraint{
					StructName: "T", Table: "t", Name: constraint.Name, Type: constraint.Type, Columns: constraint.ColumnNames,
				})
			}
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
			c.Assert(err, qt.IsNil)

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestColumnTypeChangeUnderAnIndexOrAKey_FailurePath refuses to change the
// type of n from int to bigint on SQL Server while an index, a UNIQUE
// constraint or a computed column depends on it: the server answers the ALTER
// COLUMN with Msg 5074 and the plan does not take them out of the way, so the
// refusal comes before any statement runs (stokaro/ptah#7371).
func TestColumnTypeChangeUnderAnIndexOrAKey_FailurePath(t *testing.T) {
	tests := []struct {
		name        string
		indexes     []catalog.Index
		constraints []catalog.Constraint
		computed    string
		want        string
	}{
		{
			name:     "index",
			indexes:  []catalog.Index{{Name: "ix_n", TableName: "t", Columns: []string{"n"}}},
			computed: "([id]+(1))",
			want:     `.*column "n" of table "t" cannot change while index "ix_n" depends on it: SQL Server refuses the ALTER COLUMN with error 5074; drop the index in a change of its own first`,
		},
		{
			name:        "UNIQUE constraint",
			constraints: []catalog.Constraint{{Name: "uq_n", TableName: "t", Type: "UNIQUE", ColumnNames: []string{"n"}}},
			indexes:     []catalog.Index{{Name: "uq_n", TableName: "t", Columns: []string{"n"}, IsUnique: true}},
			computed:    "([id]+(1))",
			want:        `.*column "n" of table "t" cannot change while unique constraint "uq_n" depends on it.*`,
		},
		{
			name:     "computed column",
			computed: "([n]+(1))",
			want:     `.*column "n" of table "t" cannot change while computed column "n1" depends on it.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := heldTable()
			current.Indexes, current.Constraints = test.indexes, test.constraints
			current.Tables[0].Columns = append(current.Tables[0].Columns,
				catalog.Column{Name: "n1", DataType: "int", IsNullable: "YES", GeneratedExpression: new(test.computed)})
			desired := widenedTable()
			desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "T", Name: "n1", Type: "int", Nullable: true})
			for _, constraint := range test.constraints {
				desired.Constraints = append(desired.Constraints, schemamodel.Constraint{
					StructName: "T", Table: "t", Name: constraint.Name, Type: constraint.Type, Columns: constraint.ColumnNames,
				})
			}
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
			c.Assert(err, qt.IsNil)

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestColumnNullabilityChangeUnderAKey_HappyPath makes s NOT NULL under a
// CHECK that reads it, which SQL Server takes with the CHECK in place
// (measured on SQL Server 2025), so the plan and its rollback are the column
// change alone and the CHECK stays.
func TestColumnNullabilityChangeUnderAKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := columnSOfType("NVARCHAR(10)", "nvarchar(10)", "", nil,
		[]catalog.Constraint{{Name: "ck_s", TableName: "t", Type: "CHECK", CheckClause: new("len(s) > 0")}})
	desired.Constraints = []schemamodel.Constraint{{StructName: "T", Table: "t", Name: "ck_s", Type: "CHECK", CheckExpression: "len(s) > 0"}}
	desired.Fields[1].Nullable = false

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"alter s"})
	c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"alter s"})
}

// TestColumnNullabilityChangeUnderAKey_FailurePath refuses NULL to NOT NULL of
// s under an index, alone or with a longer length, and under a computed
// column: SQL Server answers the ALTER COLUMN with Msg 5074 while either
// stands (measured on SQL Server 2025), so the refusal comes before any
// statement runs. NOT NULL to NULL under an index is a change the server
// takes, but its rollback is NULL to NOT NULL, so a plan with a rollback is
// refused for it.
func TestColumnNullabilityChangeUnderAKey_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		declared string
		nullable bool
		computed string
		indexes  []catalog.Index
		want     string
	}{
		{
			name: "NOT NULL under an index", held: "YES", declared: "nvarchar(10)",
			indexes: []catalog.Index{{Name: "ix_s", TableName: "t", Columns: []string{"s"}}},
			want:    `.*the type, collation or nullability of column "s" of table "t" cannot change while index "ix_s" depends on it.*`,
		},
		{
			name: "a longer NOT NULL under an index", held: "YES", declared: "nvarchar(20)",
			indexes: []catalog.Index{{Name: "ix_s", TableName: "t", Columns: []string{"s"}}},
			want:    `.*column "s" of table "t" cannot change while index "ix_s" depends on it.*`,
		},
		{
			name: "NOT NULL under a computed column", held: "YES", declared: "nvarchar(10)", computed: "(len([s]))",
			want: `.*column "s" of table "t" cannot change while computed column "n1" depends on it.*`,
		},
		{
			name: "the rollback of NULL under an index", held: "NO", declared: "nvarchar(10)", nullable: true,
			indexes: []catalog.Index{{Name: "ix_s", TableName: "t", Columns: []string{"s"}}},
			want:    `error planning reverse migration: .*column "s" of table "t" cannot change while index "ix_s" depends on it.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType("NVARCHAR(10)", test.declared, test.computed, test.indexes, nil)
			desired.Fields[1].Nullable = test.nullable
			current.Tables[0].Columns[1].IsNullable = test.held
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
			c.Assert(err, qt.IsNil)

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// widenedKeyTables holds `u (code nvarchar(10))`, keyed on code, and `t (id,
// code nvarchar(10))` with a foreign key the server named from t.code to
// u.code, in the state given, read as the SQL Server reader reads them; and
// declares both columns nvarchar(20), with the foreign key unnamed.
func widenedKeyTables(disabled bool) (*schemamodel.Database, *catalog.Database) {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "U", Name: "u", PrimaryKey: []string{"code"}},
			{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "code", Type: "nvarchar(20)", Primary: true},
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "code", Type: "nvarchar(20)", Nullable: true, Foreign: "u(code)"},
		},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{
				{Name: "code", DataType: "NVARCHAR", ColumnType: "NVARCHAR(10)", IsNullable: "NO", IsPrimaryKey: true, TypeIsDeclaredText: true},
			}},
			{Name: "t", Columns: []catalog.Column{
				{Name: "id", DataType: "INT", ColumnType: "INT", IsNullable: "NO", IsPrimaryKey: true, TypeIsDeclaredText: true},
				{Name: "code", DataType: "NVARCHAR", ColumnType: "NVARCHAR(10)", IsNullable: "YES", TypeIsDeclaredText: true},
			}},
		},
		Constraints: []catalog.Constraint{{
			Name: "FK__t__code__4AB81AF0", TableName: "t", Type: "FOREIGN KEY", ColumnName: "code", ColumnNames: []string{"code"},
			ForeignTable: new("u"), ForeignColumn: new("code"), ForeignColumns: []string{"code"},
			GeneratedName: true, Disabled: disabled, NotValid: disabled,
		}},
	}
	return desired, current
}

// foreignKeyLookups names each foreign key drop of nodes that finds the key
// by its columns and the table it references, as the server named it, with
// those columns and that table, and the twins it counts and keeps where it
// counts any.
func foreignKeyLookups(nodes []ast.Node) []string {
	var lookups []string
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			op, ok := operation.(*ast.DropConstraintOperation)
			if !ok || !op.ForeignKey || !op.GeneratedName {
				continue
			}
			lookup := op.ConstraintName + " (" + strings.Join(op.Columns, ", ") + ") REFERENCES " + op.ForeignTable
			if op.TwinState {
				lookup += fmt.Sprintf(", twins %d, kept %d", op.Twins, op.TwinsKept)
			}
			lookups = append(lookups, lookup)
		}
	}
	return lookups
}

// TestColumnTypeChangeUnderAServerNamedForeignKey_HappyPath widens t.code and
// the key column it references, u.code, under a foreign key the server named.
// SQL Server refuses the ALTER COLUMN of either while the key stands, with
// error 5074, so the plan drops the key ahead of the change and adds it back
// after, and the rollback does the same. Each drop finds the key by its
// columns, since another database holding it named it otherwise and a drop by
// the name read here fails there with error 3728, and each add-back leaves it
// unnamed, so the server names it again and the next comparison pairs it with
// the declaration. A key held disabled comes back unchecked and is disabled
// by its definition (stokaro/ptah#7482).
func TestColumnTypeChangeUnderAServerNamedForeignKey_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		disabled bool
		forward  []string
		rollback []string
	}{
		{
			name:     "enabled",
			forward:  []string{"drop FK__t__code__4AB81AF0", "alter code", "alter code", "add (unnamed)"},
			rollback: []string{"drop FK__t__code__4AB81AF0", "alter code", "alter code", "add (unnamed)"},
		},
		{
			name: "disabled", disabled: true,
			forward: []string{
				"drop FK__t__code__4AB81AF0", "alter code", "alter code", "add (unnamed) unchecked",
				"disable unnamed FOREIGN KEY (code) REFERENCES u", "validate FK__t__code__4AB81AF0",
			},
			rollback: []string{
				"drop FK__t__code__4AB81AF0", "alter code", "alter code", "add (unnamed) unchecked",
				"disable unnamed FOREIGN KEY (code) REFERENCES u",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := widenedKeyTables(test.disabled)

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, []string{"FK__t__code__4AB81AF0 (code) REFERENCES u"})
			c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
			c.Assert(foreignKeyLookups(plan.Reverse.Nodes), qt.DeepEquals, []string{"FK__t__code__4AB81AF0 (code) REFERENCES u"})
		})
	}
}

// heldForeignKey is a foreign key from t.code to code of referenced, read
// as the SQL Server reader reads it: referenced is u for dbo.u, whose schema
// the reader leaves out.
func heldForeignKey(name, referenced string, serverNamed bool) catalog.Constraint {
	key := catalog.Constraint{
		Name: name, TableName: "t", Type: "FOREIGN KEY", ColumnName: "code", ColumnNames: []string{"code"},
		ForeignTable: new(referenced), ForeignColumn: new("code"), ForeignColumns: []string{"code"}, GeneratedName: serverNamed,
	}
	if schema, table, qualified := strings.Cut(referenced, "."); qualified {
		key.ForeignSchema, key.ForeignTable = schema, new(table)
	}
	return key
}

// TestColumnTypeChangeUnderServerNamedForeignKeyTwins_HappyPath widens t.code
// and u.code where the database holds two foreign keys the server named
// from t.code to u.code, and the declaration one, unnamed. The declaration
// pairs with one key and the other is removed, and the plan drops both ahead
// of the change. The lookup of each finds both keys, which cannot be told
// apart, so each drop counts the other as a twin the plan does not keep: the
// first drop finds two and the second one. Counted alone, each expects one
// and the first finds two and drops none.
func TestColumnTypeChangeUnderServerNamedForeignKeyTwins_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := widenedKeyTables(false)
	current.Constraints = []catalog.Constraint{
		heldForeignKey("FK__t__code__4AB81AF0", "u", true), heldForeignKey("FK__t__code__5BC9C9F1", "u", true),
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{
		"drop FK__t__code__5BC9C9F1", "drop FK__t__code__4AB81AF0", "alter code", "alter code", "add (unnamed)",
	})
	c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, []string{
		"FK__t__code__5BC9C9F1 (code) REFERENCES u, twins 1, kept 0", "FK__t__code__4AB81AF0 (code) REFERENCES u, twins 1, kept 0",
	})
}

// TestColumnTypeChangeUnderServerNamedForeignKeysToTwoTables_HappyPath
// widens t.code where the database holds a foreign key the server named from
// t.code to dbo.u and another to s1.u, and the declaration both, unnamed.
// Each drop finds its key by the table it references as well as by its
// columns, and counts no twin: the key to the other table is not one. Found
// by the columns alone, both lookups take the key to s1.u, the second finds
// two, and the migration stops halfway. The key to dbo.u is disabled, and the
// declaration of the key to u takes its state, never that of the key to s1.u
// the database lists first.
func TestColumnTypeChangeUnderServerNamedForeignKeysToTwoTables_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := widenedKeyTables(false)
	desired.Tables = append(desired.Tables, schemamodel.Table{StructName: "S1U", Name: "u", Schema: "s1", PrimaryKey: []string{"code"}})
	desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "S1U", Name: "code", Type: "nvarchar(20)", Primary: true})
	desired.Constraints = append(desired.Constraints, schemamodel.Constraint{
		StructName: "T", Table: "t", Name: "fk_t_code_s1", NameDerived: true, Type: "FOREIGN KEY",
		Columns: []string{"code"}, ForeignTable: "s1.u", ForeignColumns: []string{"code"},
	})
	current.Tables = append(current.Tables, catalog.Table{Name: "u", Schema: "s1", Columns: []catalog.Column{
		{Name: "code", DataType: "NVARCHAR", ColumnType: "NVARCHAR(10)", IsNullable: "NO", IsPrimaryKey: true, TypeIsDeclaredText: true},
	}})
	toU := heldForeignKey("FK__t__code__4AB81AF0", "u", true)
	toU.Disabled, toU.NotValid = true, true
	current.Constraints = []catalog.Constraint{heldForeignKey("FK__t__code__5BC9C9F1", "s1.u", true), toU}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, []string{
		"FK__t__code__4AB81AF0 (code) REFERENCES u", "FK__t__code__5BC9C9F1 (code) REFERENCES s1.u",
	})
	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.Contains, "disable unnamed FOREIGN KEY (code) REFERENCES u")
	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.Not(qt.Contains), "disable unnamed FOREIGN KEY (code) REFERENCES s1.u")
}

// TestColumnTypeChangeUnderAUserNamedKeyBesideAServerNamedTwin_HappyPath
// widens t.code and u.code where the database holds fk_t_code, the name the
// declaration derives for its unnamed foreign key, named by its author, and
// beside it a foreign key the server named on the same columns. The
// declaration pairs with fk_t_code by name and the server-named key is
// removed, so the plan drops fk_t_code by its name and the other by its
// lookup, and adds fk_t_code back under its name. Found by its columns, the
// declaration's key resolves to the server-named one, both drops take it, and
// fk_t_code is never dropped.
func TestColumnTypeChangeUnderAUserNamedKeyBesideAServerNamedTwin_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := widenedKeyTables(false)
	current.Constraints = []catalog.Constraint{
		heldForeignKey("fk_t_code", "u", false), heldForeignKey("FK__t__code__4AB81AF0", "u", true),
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{
		"drop FK__t__code__4AB81AF0", "drop fk_t_code", "alter code", "alter code", "add fk_t_code",
	})
	c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, []string{"FK__t__code__4AB81AF0 (code) REFERENCES u"})
}

// TestColumnTypeChangeUnderAKeyDeclaredByTheServersName_HappyPath widens
// t.code where the database holds two foreign keys the server named on it to
// u, and the declaration names one of them, FK__t__code__4AB81AF0, and leaves
// another unnamed. The named declaration takes its key by name; the unnamed one
// takes the other key, never the one already taken, so each key is dropped
// once. Taking the first key again, the plan drops it twice and the second
// lookup finds none.
func TestColumnTypeChangeUnderAKeyDeclaredByTheServersName_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := widenedKeyTables(false)
	desired.Constraints = []schemamodel.Constraint{{
		Name: "FK__t__code__4AB81AF0", Type: "FOREIGN KEY", Table: "t", Columns: []string{"code"},
		ForeignTable: "u", ForeignColumns: []string{"code"},
	}}
	current.Constraints = []catalog.Constraint{
		heldForeignKey("FK__t__code__4AB81AF0", "u", true), heldForeignKey("FK__t__code__5BC9C9F1", "u", true),
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, []string{
		"FK__t__code__4AB81AF0 (code) REFERENCES u, twins 1, kept 0", "FK__t__code__5BC9C9F1 (code) REFERENCES u, twins 1, kept 0",
	})
}

// TestRemovalOfServerNamedForeignKeysOnOneColumn_HappyPath removes, with no
// column change, the foreign keys the server named from t.code. Two keys to
// one table are twins the lookup cannot tell apart, so each removal counts
// the other and keeps none. A key to s1.u beside a key to dbo.u is not a twin:
// the lookup finds each by the table it references, so neither counts the
// other, and counted as twins each would expect a key the lookup never finds.
func TestRemovalOfServerNamedForeignKeysOnOneColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		held []catalog.Constraint
		want []string
	}{
		{
			name: "twins to one table",
			held: []catalog.Constraint{heldForeignKey("FK__t__code__4AB81AF0", "u", true), heldForeignKey("FK__t__code__5BC9C9F1", "u", true)},
			want: []string{
				"FK__t__code__4AB81AF0 (code) REFERENCES u, twins 1, kept 0", "FK__t__code__5BC9C9F1 (code) REFERENCES u, twins 1, kept 0",
			},
		},
		{
			name: "keys to two tables",
			held: []catalog.Constraint{heldForeignKey("FK__t__code__4AB81AF0", "u", true), heldForeignKey("FK__t__code__5BC9C9F1", "s1.u", true)},
			want: []string{"FK__t__code__4AB81AF0 (code) REFERENCES u", "FK__t__code__5BC9C9F1 (code) REFERENCES s1.u"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := widenedKeyTables(false)
			desired.Fields = []schemamodel.Field{
				{StructName: "U", Name: "code", Type: "nvarchar(10)", Primary: true},
				{StructName: "T", Name: "id", Type: "int", Primary: true},
				{StructName: "T", Name: "code", Type: "nvarchar(10)", Nullable: true},
				{StructName: "S1U", Name: "code", Type: "nvarchar(10)", Primary: true},
			}
			desired.Tables = append(desired.Tables, schemamodel.Table{StructName: "S1U", Name: "u", Schema: "s1", PrimaryKey: []string{"code"}})
			current.Tables = append(current.Tables, catalog.Table{Name: "u", Schema: "s1", Columns: []catalog.Column{
				{Name: "code", DataType: "NVARCHAR", ColumnType: "NVARCHAR(10)", IsNullable: "NO", IsPrimaryKey: true, TypeIsDeclaredText: true},
			}})
			current.Constraints = test.held

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(foreignKeyLookups(plan.Forward.Nodes), qt.DeepEquals, test.want)
		})
	}
}
