package lint_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

// constraintDropRules keeps the constraint-drop rule codes of codes: the
// untyped DROP CONSTRAINT rule and the typed CD family.
func constraintDropRules(codes []string) []string {
	return slices.DeleteFunc(codes, func(code string) bool {
		return !strings.HasPrefix(code, "integrity/drop-") || code == "integrity/drop-not-null"
	})
}

// TestLintFS_ConstraintAddedBack pins which constraint drops an up file that
// adds the constraint back still reports. A planner drops a CHECK or a foreign
// key around a column type change and adds it back under the same name,
// because SQL Server refuses ALTER COLUMN while the constraint reads the
// column and MySQL refuses the change under a foreign key. Nothing is lost,
// so migrations up must not ask for --allow-destructive. A drop the file does
// not add back, adds back under another name or on another table, or adds
// back before it drops, is still reported (stokaro/ptah#7379).
func TestLintFS_ConstraintAddedBack(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "a SQL Server CHECK the server named, dropped by its definition",
			dialect: "sqlserver",
			sql:     sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([a]<[b])"}.Statement(),
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a SQL Server CHECK around a column type change",
			dialect: "sqlserver",
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want: []string{},
		},
		{
			name:    "a SQL Server foreign key added back unchecked",
			dialect: "sqlserver",
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_u];\n" +
				"ALTER TABLE [dbo].[c] ALTER COLUMN [u_id] bigint NULL;\n" +
				"ALTER TABLE [dbo].[c] WITH NOCHECK ADD CONSTRAINT [fk_c_u] FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
			want: []string{},
		},
		{
			name:    "two drops in one statement, both added back",
			dialect: "postgres",
			sql: "ALTER TABLE t DROP CONSTRAINT a, DROP CONSTRAINT b;\n" +
				"ALTER TABLE t ADD CONSTRAINT b CHECK (n < 9), ADD CONSTRAINT a CHECK (n > 0);",
			want: []string{},
		},
		{
			name:    "a MySQL foreign key and CHECK",
			dialect: "mysql",
			sql: "ALTER TABLE c DROP FOREIGN KEY fk_c_u, DROP CHECK ck_c;\n" +
				"ALTER TABLE c MODIFY COLUMN u_id bigint NULL;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_u FOREIGN KEY (u_id) REFERENCES u (id), ADD CONSTRAINT ck_c CHECK (u_id > 0);",
			want: []string{},
		},
		{
			name:    "a MySQL primary key",
			dialect: "mysql",
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD PRIMARY KEY (id, k);",
			want:    []string{},
		},
		{
			name:    "not added back",
			dialect: "sqlserver",
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added back under another name",
			dialect: "sqlserver",
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ba] CHECK ([a] < [b]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added on another table",
			dialect: "sqlserver",
			sql:     "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER TABLE [dbo].[u] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "added before the drop",
			dialect: "postgres",
			sql:     "ALTER TABLE t ADD CONSTRAINT a CHECK (n > 0);\nALTER TABLE t DROP CONSTRAINT a;",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "one of two drops added back",
			dialect: "postgres",
			sql:     "ALTER TABLE t DROP CONSTRAINT a, DROP CONSTRAINT b;\nALTER TABLE t ADD CONSTRAINT a CHECK (n > 0);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a MySQL foreign key not added back",
			dialect: "mysql",
			sql:     "ALTER TABLE c DROP FOREIGN KEY fk_c_u;\nALTER TABLE c ADD CONSTRAINT ck_c CHECK (u_id > 0);",
			want:    []string{"integrity/drop-foreign-key"},
		},
		{
			name:    "a MySQL primary key not added back",
			dialect: "mysql",
			sql:     "ALTER TABLE c DROP PRIMARY KEY;\nALTER TABLE c ADD UNIQUE (id);",
			want:    []string{"integrity/drop-primary-key"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := constraintDropRules(lintOneDialect(c, test.dialect, test.sql))

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
