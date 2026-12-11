package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

// disabledConstraintSchema is a table t with a CHECK and a foreign key to p,
// of the given type and name for the CHECK, each declared disabled.
func disabledConstraintSchema(checkType, checkName string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "P", Name: "p", PrimaryKey: []string{"id"}},
			{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "P", Name: "id", Type: "INT", Primary: true},
			{StructName: "T", Name: "id", Type: "INT", Primary: true},
			{StructName: "T", Name: "n", Type: "INT", Nullable: true},
			{StructName: "T", Name: "p_id", Type: "INT", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "T", Table: "t", Name: checkName, Type: checkType, CheckExpression: "n > 0", Columns: []string{"n"}, Disabled: true},
			{
				StructName: "T", Table: "t", Name: "fk_p", Type: "FOREIGN KEY", Columns: []string{"p_id"},
				ForeignTable: "p", ForeignColumn: "id", Disabled: true,
			},
		},
	}
}

// TestRenderDisabledConstraint_HappyPath writes a schema whose CHECK and
// foreign key are declared disabled for SQL Server, the one target with
// [capability.DisabledConstraints]: each constraint is created and then
// disabled, the foreign key once it exists (stokaro/ptah#7359).
func TestRenderDisabledConstraint_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
		disabledConstraintSchema("CHECK", "ck_n"), "sqlserver", capability.ForDialect("sqlserver"))

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Matches,
		`(?s).*FOREIGN KEY \(\[p_id\]\) REFERENCES.*`+
			`ALTER TABLE \[t\] NOCHECK CONSTRAINT \[ck_n\];.*ALTER TABLE \[t\] NOCHECK CONSTRAINT \[fk_p\];.*`)
}

// TestRenderDisabledConstraint_FailurePath refuses a disabled constraint on a
// target that writes none, where it would refuse the rows its author chose to
// keep, and one the statement that disables it could not name or address.
func TestRenderDisabledConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, checkType, checkName, wantErr string
	}{
		{
			name: "PostgreSQL", dialect: "postgres", checkType: "CHECK", checkName: "ck_n",
			wantErr: `.*constraint "ck_n" is declared disabled, which requires target capability disabled_constraints, unavailable on this postgres target`,
		},
		{
			name: "Oracle", dialect: "oracle", checkType: "CHECK", checkName: "ck_n",
			wantErr: `.*constraint "ck_n" is declared disabled, which requires target capability disabled_constraints, unavailable on this oracle target`,
		},
		{
			name: "no name", dialect: "sqlserver", checkType: "CHECK", checkName: "",
			wantErr: `.*is declared disabled without a name: the statement that disables a constraint names it`,
		},
		{
			name: "a UNIQUE", dialect: "sqlserver", checkType: "UNIQUE", checkName: "uq_n",
			wantErr: `UNIQUE constraint "uq_n" is declared disabled: only a CHECK or a foreign key can be`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(
				disabledConstraintSchema(test.checkType, test.checkName), test.dialect, capability.ForDialect(test.dialect))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestRenderDisabledConstraint_RefusalIsUnsupported reports the missing
// capability as an unsupported feature, as a NOT ENFORCED CHECK does.
func TestRenderDisabledConstraint_RefusalIsUnsupported(t *testing.T) {
	c := qt.New(t)

	_, err := builtin.GetOrderedCreateStatementsWithCapabilities(
		disabledConstraintSchema("CHECK", "ck_n"), "postgres", capability.Postgres18())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}
