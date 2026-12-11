package sqlschema_test

import (
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// disabledStateOf lists each CHECK and foreign key constraint as
// `<name>: disabled=<bool>`, sorted.
func disabledStateOf(database schemamodel.Database) []string {
	var described []string
	for _, constraint := range database.Constraints {
		if constraint.Type != "CHECK" && constraint.Type != "FOREIGN KEY" {
			continue
		}
		described = append(described, constraint.Name+": disabled="+strconv.FormatBool(constraint.Disabled))
	}
	slices.Sort(described)
	return described
}

// TestRead_DisabledConstraint_HappyPath reads NOCHECK CONSTRAINT onto the
// CHECK or foreign key of the table it names, in the spelling schema inspect
// writes for SQL Server, where a bracketed name names the same constraint
// (stokaro/ptah#7359).
func TestRead_DisabledConstraint_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte(
		"CREATE TABLE [dbo].[p] ([id] INT NOT NULL, CONSTRAINT [p_pkey] PRIMARY KEY ([id]));\n"+
			"CREATE TABLE [dbo].[t] ([id] INT NOT NULL, [n] INT NULL, [p_id] INT NULL, "+
			"CONSTRAINT [t_pkey] PRIMARY KEY ([id]), CONSTRAINT [ck_n] CHECK (([n]>(0))), CONSTRAINT [ck_id] CHECK (([id]>(0))));\n"+
			"ALTER TABLE [dbo].[t] ADD CONSTRAINT [fk_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);\n"+
			"ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [fk_p];\n"+
			"ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];\n"), "sqlserver")

	c.Assert(err, qt.IsNil)
	c.Assert(disabledStateOf(database), qt.DeepEquals, []string{"ck_id: disabled=false", "ck_n: disabled=true", "fk_p: disabled=true"})
}

// TestRead_DisabledConstraint_FailurePath refuses NOCHECK CONSTRAINT on a name
// the table holds no CHECK or foreign key under, on one written on its column,
// which has no room for the state, and on ALL, which names no constraint.
func TestRead_DisabledConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name, sql, wantErr string
	}{
		{
			name:    "a name the table does not hold",
			sql:     "CREATE TABLE t (n int);\nALTER TABLE t NOCHECK CONSTRAINT ck_missing;",
			wantErr: `.*ALTER TABLE t NOCHECK CONSTRAINT ck_missing names no CHECK or foreign key this schema declares by that name`,
		},
		{
			name:    "a CHECK written on its column",
			sql:     "CREATE TABLE t (n int CONSTRAINT ck_n CHECK (n > 0));\nALTER TABLE t NOCHECK CONSTRAINT ck_n;",
			wantErr: `.*ALTER TABLE t NOCHECK CONSTRAINT ck_n names a constraint written on a column; write it as a constraint of the table`,
		},
		{
			name:    "ALL",
			sql:     "CREATE TABLE t (n int, CONSTRAINT ck_n CHECK (n > 0));\nALTER TABLE t NOCHECK CONSTRAINT ALL;",
			wantErr: `.*ALTER TABLE t NOCHECK CONSTRAINT ALL names no CHECK or foreign key this schema declares by that name`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "sqlserver")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Constraints, qt.HasLen, 0)
		})
	}
}
