package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
)

// heldIn answers the type each "table.column" of columns holds, under the
// table's name as the statement wrote it, and nothing for any other column.
func heldIn(columns map[string]string) roundingscan.HeldColumn {
	return func(table tableref.Ref, column string) (string, string, bool) {
		typ, found := columns[table.Name+"."+column]
		return table.Name, typ, found
	}
}

// TestFromStatements_HappyPath reads the conversions a plan's statements make
// as the dialect's parser reads them, whatever else the plan holds, and lists
// each one that would change a stored value.
func TestFromStatements_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		statements []string
		held       map[string]string
		want       []roundingscan.Change
	}{
		{
			name:    "a lower scale among other statements",
			dialect: "postgres",
			statements: []string{
				"CREATE FUNCTION one() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;",
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1);`,
			},
			held: map[string]string{"prices.amount": "numeric(8,3)"},
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:    "a column widened, then narrowed below what it held",
			dialect: "postgres",
			statements: []string{
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,3);`,
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,2);`,
			},
			held: map[string]string{"prices.amount": "numeric(8,1)"},
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,2)"}},
		},
		{
			name:       "a zone removed",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE "events" ALTER COLUMN "at" TYPE timestamp(6);`},
			held:       map[string]string{"events.at": "timestamptz(6)"},
			want:       []roundingscan.Change{{Table: "events", Column: "at", HeldType: "timestamptz(6)", DeclaredType: "timestamp(6)", Temporal: true}},
		},
		{
			name:       "MySQL MODIFY COLUMN",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` decimal(8,1) NULL;"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "SQL Server ALTER COLUMN",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE [prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL;"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, row.statements, heldIn(row.held))

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.DeepEquals, row.want)
		})
	}
}

// TestFromStatements_NoChange lists no conversion where no stored value would
// change: a wider type, a column the database does not hold yet, a statement
// that changes no type, and an engine that refuses the conversion itself.
func TestFromStatements_NoChange(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		statements []string
		held       map[string]string
	}{
		{"a wider scale", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,3);`}, map[string]string{"prices.amount": "numeric(8,1)"}},
		{"a column the plan adds", "postgres", []string{
			`ALTER TABLE "prices" ADD COLUMN "net" numeric(8,3);`,
			`ALTER TABLE "prices" ALTER COLUMN "net" TYPE numeric(8,1);`,
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"an ALTER TABLE the parser does not read, with no word that changes a type", "postgres", []string{
			`ALTER TABLE "prices" ENABLE ROW LEVEL SECURITY;`,
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"only a default", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "amount" SET DEFAULT 1;`}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"an engine that refuses the conversion itself", "oracle", []string{`ALTER TABLE "PRICES" MODIFY ("AMOUNT" NUMBER(8,1));`}, map[string]string{"PRICES.AMOUNT": "NUMBER(8,3)"}},
		{"no statements", "postgres", nil, map[string]string{"prices.amount": "numeric(8,3)"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, row.statements, heldIn(row.held))

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.HasLen, 0)
		})
	}
}

// TestFromStatements_FailurePath refuses an ALTER TABLE the parser cannot read
// when its words can change a column's type: what it converts cannot be told,
// so whether it rounds a stored value cannot either.
func TestFromStatements_FailurePath(t *testing.T) {
	c := qt.New(t)
	statements := []string{
		`ALTER TABLE "prices" ALTER COLUMN "amount" SET DEFAULT 1;`,
		`ALTER TABLE "prices" MODIFY COLUMN "amount" numeric(8,1);`,
	}

	changes, err := roundingscan.FromStatements("postgres", statements, heldIn(map[string]string{"prices.amount": "numeric(8,3)"}))

	c.Assert(err, qt.ErrorMatches, `statement 2 of the plan alters a table in a form this build cannot read, so it cannot tell whether a column type change rounds stored values: .*`)
	c.Assert(changes, qt.IsNil)
}
